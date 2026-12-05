"""Step 2 — GitHub API exploration (R1).

Exploration only: no retries/backoff (Step 3) and no run-directory/manifest
layout (Step 4). Prints only structural facts (key names, counts, sizes,
timestamps, SHAs) — never names, emails, messages, tokens or patch text.

Run from ``project/``:  python -m src.explore_api
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

from src.config import PipelineConfig, get_github_token, load_config

RATE_HEADERS = (
    "X-RateLimit-Limit",
    "X-RateLimit-Remaining",
    "X-RateLimit-Used",
    "X-RateLimit-Reset",
    "X-RateLimit-Resource",
)


def build_session(cfg: PipelineConfig, token: str) -> requests.Session:
    s = requests.Session()
    s.headers.update(
        {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": cfg.github_api.api_version,
            "User-Agent": cfg.github_api.user_agent,
        }
    )
    return s


def timed_get(
    session: requests.Session,
    url: str,
    params: dict[str, Any] | None,
    cfg: PipelineConfig,
) -> tuple[requests.Response, dict[str, Any]]:
    api = cfg.github_api
    start = time.perf_counter()
    resp = session.get(
        url,
        params=params,
        timeout=(api.connect_timeout_seconds, api.read_timeout_seconds),
    )
    duration = time.perf_counter() - start
    meta = {
        "url": url,
        "status": resp.status_code,
        "duration_s": round(duration, 3),
        "bytes": len(resp.content),
        "link_rels": sorted(resp.links.keys()),
        "rate_limit": {h: resp.headers.get(h) for h in RATE_HEADERS},
    }
    time.sleep(api.request_pause_seconds)
    if not resp.ok:
        msg = ""
        try:
            msg = resp.json().get("message", "")
        except ValueError:
            pass
        print(f"HTTP {resp.status_code} for {url}: {msg} {meta['rate_limit']}")
        resp.raise_for_status()
    return resp, meta


def write_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def explore_repo(
    session: requests.Session,
    cfg: PipelineConfig,
    owner: str,
    name: str,
    args: argparse.Namespace,
    now: datetime,
) -> dict[str, Any]:
    base = cfg.github_api.base_url
    result: dict[str, Any] = {"repository": f"{owner}/{name}"}
    sample_dir = cfg.storage.raw_dir / "_exploration" / owner / name

    # 1. Repository metadata
    resp, meta = timed_get(session, f"{base}/repos/{owner}/{name}", None, cfg)
    info = resp.json()
    default_branch = info["default_branch"]
    result["repo_info"] = {
        "default_branch": default_branch,
        "license_spdx": (info.get("license") or {}).get("spdx_id"),
        "language": info.get("language"),
        "size_kb": info.get("size"),
        "request": meta,
    }

    # 2. Commit list with pagination
    since_dt = now - timedelta(days=args.days)
    params: dict[str, Any] | None = {
        "sha": default_branch,
        "since": iso(since_dt),
        "until": iso(now),
        "per_page": cfg.github_api.per_page,
    }
    url: str | None = f"{base}/repos/{owner}/{name}/commits"
    commits: list[dict[str, Any]] = []
    pages: list[dict[str, Any]] = []
    first_page_bytes: bytes | None = None
    while url and len(pages) < args.max_pages:
        resp, meta = timed_get(session, url, params, cfg)
        params = None  # next link already carries the query string
        body = resp.json()
        if first_page_bytes is None:
            first_page_bytes = resp.content
        meta["records"] = len(body)
        pages.append(meta)
        commits.extend(body)
        url = resp.links.get("next", {}).get("url")
    truncated = url is not None

    list_info: dict[str, Any] = {
        "window_days": args.days,
        "since": iso(since_dt),
        "until": iso(now),
        "pages": len(pages),
        "total_commits": len(commits),
        "truncated_by_max_pages": truncated,
        "page_requests": pages,
    }
    if commits:
        first = commits[0]
        list_info["item_keys"] = sorted(first.keys())
        list_info["commit_object_keys"] = sorted(first["commit"].keys())
        list_info["list_items_have_files"] = "files" in first
        list_info["items_with_parents_gt1"] = sum(
            1 for c in commits if len(c.get("parents", [])) > 1
        )
        # 3. Timestamps (author vs committer)
        a_dates = [c["commit"]["author"]["date"] for c in commits]
        c_dates = [c["commit"]["committer"]["date"] for c in commits]
        list_info["timestamps"] = {
            "author_min": min(a_dates),
            "author_max": max(a_dates),
            "committer_min": min(c_dates),
            "committer_max": max(c_dates),
            "author_ne_committer": sum(a != c for a, c in zip(a_dates, c_dates)),
            "author_before_since": sum(d < iso(since_dt) for d in a_dates),
            "committer_before_since": sum(d < iso(since_dt) for d in c_dates),
        }
    result["commit_list"] = list_info
    if first_page_bytes is not None and not args.no_samples:
        write_atomic(sample_dir / "commit_list_page1.json", first_page_bytes)

    # 4. Commit details (with file pagination)
    details: list[dict[str, Any]] = []
    for idx, c in enumerate(commits[: args.detail_sample]):
        sha = c["sha"]
        durl: str | None = f"{base}/repos/{owner}/{name}/commits/{sha}"
        dparams: dict[str, Any] | None = {"per_page": 300}
        dpages = 0
        total_bytes = 0
        total_duration = 0.0
        files: list[dict[str, Any]] = []
        first_body: bytes | None = None
        stats = None
        while durl:
            resp, meta = timed_get(session, durl, dparams, cfg)
            dparams = None
            dpages += 1
            total_bytes += meta["bytes"]
            total_duration += meta["duration_s"]
            if first_body is None:
                first_body = resp.content
            body = resp.json()
            stats = body.get("stats")
            files.extend(body.get("files", []))
            durl = resp.links.get("next", {}).get("url")
        with_patch = [f for f in files if "patch" in f]
        details.append(
            {
                "sha": sha,
                "pages": dpages,
                "bytes": total_bytes,
                "duration_s": round(total_duration, 3),
                "files": len(files),
                "stats": stats,
                "file_keys": sorted(files[0].keys()) if files else [],
                "statuses": sorted({f.get("status") for f in files}),
                "files_with_patch": len(with_patch),
                "files_without_patch": len(files) - len(with_patch),
                "max_patch_chars": max((len(f["patch"]) for f in with_patch), default=0),
                "extensions": sorted(
                    {
                        os.path.splitext(f["filename"])[1].lstrip(".") or "(none)"
                        for f in files
                    }
                ),
            }
        )
        if idx == 0 and first_body is not None and not args.no_samples:
            write_atomic(sample_dir / "commit_detail_first.json", first_body)
    result["commit_details"] = details
    return result


def print_summary(results: list[dict[str, Any]]) -> None:
    print("\n=== Summary ===")
    for r in results:
        ri, cl = r["repo_info"], r["commit_list"]
        print(
            f"\n{r['repository']}: branch={ri['default_branch']} "
            f"license={ri['license_spdx']} lang={ri['language']}"
        )
        print(
            f"  list: commits={cl['total_commits']} pages={cl['pages']} "
            f"avg_page_bytes={_avg([p['bytes'] for p in cl['page_requests']])} "
            f"avg_page_s={_avg([p['duration_s'] for p in cl['page_requests']])}"
        )
        if "timestamps" in cl:
            t = cl["timestamps"]
            print(
                f"  timestamps: author!=committer={t['author_ne_committer']} "
                f"author<since={t['author_before_since']} "
                f"committer<since={t['committer_before_since']}; "
                f"list items have files={cl['list_items_have_files']}"
            )
        d = r["commit_details"]
        if d:
            print(
                f"  details(n={len(d)}): avg_bytes={_avg([x['bytes'] for x in d])} "
                f"avg_s={_avg([x['duration_s'] for x in d])} "
                f"avg_files={_avg([x['files'] for x in d])} "
                f"files_with_patch={sum(x['files_with_patch'] for x in d)} "
                f"without={sum(x['files_without_patch'] for x in d)} "
                f"max_pages={max(x['pages'] for x in d)}"
            )


def _avg(values: list[float]) -> float:
    return round(sum(values) / len(values), 3) if values else 0.0


def main() -> None:
    cfg = load_config()
    parser = argparse.ArgumentParser(description="Explore the GitHub commits API.")
    parser.add_argument("--days", type=int, default=cfg.extraction.initial_window_days)
    parser.add_argument("--max-pages", type=int, default=20)
    parser.add_argument("--detail-sample", type=int, default=5)
    parser.add_argument("--no-samples", action="store_true")
    parser.add_argument("--repo", help="Limit to one 'owner/name'")
    args = parser.parse_args()

    token = get_github_token(required=True)
    session = build_session(cfg, token)
    now = datetime.now(timezone.utc)

    results = []
    for repo in cfg.repositories:
        if args.repo and repo.full_name != args.repo:
            continue
        print(f"Exploring {repo.full_name} ...")
        results.append(explore_repo(session, cfg, repo.owner, repo.name, args, now))

    print_summary(results)
    last_rate = results[-1]["commit_details"] or results[-1]["commit_list"]["page_requests"]
    rl = (
        results[-1]["repo_info"]["request"]["rate_limit"]
        if not last_rate
        else None
    )
    cfg.storage.logs_dir.mkdir(parents=True, exist_ok=True)
    out = cfg.storage.logs_dir / f"api_exploration_{now.strftime('%Y%m%dT%H%M%SZ')}.json"
    write_atomic(out, json.dumps({"run_at": iso(now), "args": vars(args), "results": results}, indent=2).encode())
    pr = results[-1]["commit_list"]["page_requests"]
    if pr:
        rl = pr[-1]["rate_limit"]
    print(f"\nLast observed rate limit: {rl}")
    print(f"JSON summary: {out}")


if __name__ == "__main__":
    main()
