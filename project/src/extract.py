"""Step 3 — Robust GitHub API extraction (R2).

Reusable extraction logic independent of storage/transformation. Raw response
bodies are handed unchanged to an optional ``sink`` callback (used by Step 4).

Usage (from ``project/``)::

    python -m src.extract [--since 2026-11-01] [--until ...] [--repo owner/name]

Never logs tokens, headers, names, emails, commit messages or patch text.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

import requests

from src.config import (
    PipelineConfig,
    RepositoryConfig,
    get_github_token,
    load_config,
)

logger = logging.getLogger(__name__)


class ExtractionError(Exception):
    """Explicit, non-recoverable extraction failure."""


@dataclass
class ApiResponse:
    url: str
    status: int
    content: bytes  # unchanged response body
    duration_s: float
    attempts: int
    next_url: str | None
    rate_remaining: str | None

    def json(self) -> Any:
        return json.loads(self.content)


ResponseSink = Callable[[str, RepositoryConfig, str, int, ApiResponse], None]


class GitHubClient:
    """HTTP client with timeouts, bounded backoff and rate-limit handling."""

    def __init__(
        self,
        cfg: PipelineConfig,
        token: str | None,
        session: Any = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.cfg = cfg
        self.api = cfg.github_api
        self.session = session if session is not None else requests.Session()
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": self.api.api_version,
            "User-Agent": self.api.user_agent,
        }
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self.session.headers.update(headers)
        self._sleep = sleep
        self._clock = clock
        self.request_count = 0
        self._first_request = True
        self._wait_until: float | None = None

    # -- helpers ---------------------------------------------------------
    def _backoff(self, attempt: int) -> float:
        return min(
            self.api.max_backoff_seconds, self.api.backoff_base_seconds * 2**attempt
        )

    def _bounded(self, wait: float) -> float:
        if wait > self.api.max_rate_limit_wait_seconds:
            raise ExtractionError(
                f"rate-limit wait of {wait:.0f}s exceeds limit of "
                f"{self.api.max_rate_limit_wait_seconds:.0f}s"
            )
        return wait

    @staticmethod
    def _message(resp: Any) -> str:
        try:
            return str(resp.json().get("message", ""))
        except (ValueError, AttributeError):
            return ""

    def _retry_delay(self, resp: Any, attempt: int) -> float | None:
        status = resp.status_code
        headers = resp.headers
        if status in (403, 429) or 500 <= status <= 599:
            retry_after = headers.get("Retry-After")
            if retry_after is not None:
                try:
                    return self._bounded(float(int(retry_after)))
                except ValueError:
                    pass
        if status in (403, 429):
            if headers.get("X-RateLimit-Remaining") == "0" and headers.get(
                "X-RateLimit-Reset"
            ):
                reset = int(headers["X-RateLimit-Reset"])
                return self._bounded(max(0.0, reset - self._clock()) + 1)
        if status == 429 or 500 <= status <= 599:
            return self._backoff(attempt)
        if status == 403 and "rate limit" in self._message(resp).lower():
            return self.api.max_backoff_seconds
        return None

    # -- public ----------------------------------------------------------
    def get(self, url: str, params: dict[str, Any] | None = None) -> ApiResponse:
        last = "no attempt"
        waited = False  # a retry/backoff sleep already replaced the pause
        for attempt in range(self.api.max_retries + 1):
            if waited:
                pass
            elif self._wait_until is not None and self._wait_until > self._clock():
                self._sleep(self._bounded(self._wait_until - self._clock()))
                self._wait_until = None
            elif not self._first_request:
                self._sleep(self.api.request_pause_seconds)
            else:
                self._wait_until = None
            self._first_request = False

            start = time.perf_counter()
            self.request_count += 1
            try:
                resp = self.session.get(
                    url,
                    params=params,
                    timeout=(
                        self.api.connect_timeout_seconds,
                        self.api.read_timeout_seconds,
                    ),
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                delay = self._backoff(attempt)
                last = type(exc).__name__
                logger.warning(
                    "%s for %s (attempt %d); retrying in %.0fs",
                    last, url, attempt + 1, delay,
                )
                self._sleep(delay)
                waited = True
                continue
            duration = time.perf_counter() - start

            if 200 <= resp.status_code < 300:
                remaining = resp.headers.get("X-RateLimit-Remaining")
                reset = resp.headers.get("X-RateLimit-Reset")
                if remaining == "0" and reset:
                    self._wait_until = int(reset) + 1
                return ApiResponse(
                    url=url,
                    status=resp.status_code,
                    content=resp.content,
                    duration_s=duration,
                    attempts=attempt + 1,
                    next_url=resp.links.get("next", {}).get("url"),
                    rate_remaining=remaining,
                )

            delay = self._retry_delay(resp, attempt)
            if delay is None:
                raise ExtractionError(
                    f"HTTP {resp.status_code} for {url}: {self._message(resp)}"
                )
            last = f"HTTP {resp.status_code}"
            logger.warning(
                "%s for %s (attempt %d); retrying in %.0fs",
                last, url, attempt + 1, delay,
            )
            self._sleep(delay)
            waited = True
        raise ExtractionError(
            f"giving up on {url} after {self.api.max_retries + 1} attempts "
            f"(last: {last})"
        )

    def paginate(
        self, url: str, params: dict[str, Any] | None = None
    ) -> Iterator[ApiResponse]:
        seen: set[str] = set()
        current: str | None = url
        current_params = params
        while current:
            if current in seen:
                raise ExtractionError(f"pagination loop detected at {current}")
            seen.add(current)
            resp = self.get(current, current_params)
            yield resp
            current = resp.next_url
            current_params = None


# -- time window ---------------------------------------------------------
def parse_timestamp(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def resolve_window(
    cfg: PipelineConfig,
    since: str | None,
    until: str | None,
    now: datetime,
) -> tuple[datetime, datetime]:
    until_dt = parse_timestamp(until) if until else now
    since_dt = (
        parse_timestamp(since)
        if since
        else until_dt - timedelta(days=cfg.extraction.initial_window_days)
    )
    if since_dt >= until_dt:
        raise ValueError(f"since ({iso_z(since_dt)}) must be before until ({iso_z(until_dt)})")
    return since_dt, until_dt


def resolve_repo_window(
    cfg: PipelineConfig,
    since: str | None,
    until: str | None,
    now: datetime,
    watermark: datetime | None = None,
) -> tuple[datetime, datetime, str]:
    """Resolve (since, until, mode) for a single repository.

    - Explicit ``since`` triggers ``backfill`` mode, bypassing stored watermarks.
    - Existing ``watermark`` triggers ``incremental`` mode starting
      ``overlap_hours`` before the watermark.
    - Otherwise falls back to ``initial`` mode (``initial_window_days``).
    """
    until_dt = parse_timestamp(until) if until else now
    if since is not None:
        since_dt = parse_timestamp(since)
        mode = "backfill"
    elif watermark is not None:
        since_dt = watermark - timedelta(hours=cfg.extraction.overlap_hours)
        mode = "incremental"
    else:
        since_dt = until_dt - timedelta(days=cfg.extraction.initial_window_days)
        mode = "initial"
    if since_dt >= until_dt:
        raise ValueError(
            f"since ({iso_z(since_dt)}) must be before until ({iso_z(until_dt)})"
        )
    return since_dt, until_dt, mode


# -- repository extraction ----------------------------------------------
@dataclass
class RepoExtraction:
    repository: str
    since: datetime
    until: datetime
    default_branch: str | None = None
    status: str = "failed"
    error: str | None = None
    requests: int = 0
    list_pages: int = 0
    commits_discovered: int = 0
    duplicate_shas: int = 0
    details_retrieved: int = 0
    detail_pages: int = 0
    bytes: int = 0
    started_at: datetime | None = None
    finished_at: datetime | None = None

    @property
    def reconciled(self) -> bool:
        return self.status == "success" and self.details_retrieved == self.commits_discovered


def extract_repository(
    client: GitHubClient,
    cfg: PipelineConfig,
    repo: RepositoryConfig,
    since: datetime,
    until: datetime,
    sink: ResponseSink | None = None,
) -> RepoExtraction:
    api = cfg.github_api
    base = f"{api.base_url}/repos/{repo.owner}/{repo.name}"
    result = RepoExtraction(repository=repo.full_name, since=since, until=until)
    result.started_at = datetime.now(timezone.utc)
    start_requests = client.request_count
    try:
        resp = client.get(base)
        result.bytes += len(resp.content)
        if sink:
            sink("repo", repo, "", 0, resp)
        result.default_branch = resp.json()["default_branch"]

        shas: list[str] = []
        seen: set[str] = set()
        params = {
            "sha": result.default_branch,
            "since": iso_z(since),
            "until": iso_z(until),
            "per_page": api.per_page,
        }
        for idx, page in enumerate(client.paginate(f"{base}/commits", params), 1):
            result.list_pages += 1
            result.bytes += len(page.content)
            if sink:
                sink("commits", repo, "page", idx, page)
            for item in page.json():
                sha = item["sha"]
                if sha in seen:
                    result.duplicate_shas += 1
                else:
                    seen.add(sha)
                    shas.append(sha)
        result.commits_discovered = len(shas)
        logger.info("%s: discovered %d commits in %d list pages", repo.full_name, len(shas), result.list_pages)

        for n, sha in enumerate(shas, 1):
            for idx, page in enumerate(
                client.paginate(f"{base}/commits/{sha}", {"per_page": api.detail_per_page}), 1
            ):
                result.detail_pages += 1
                result.bytes += len(page.content)
                if sink:
                    sink("commit_detail", repo, sha, idx, page)
            result.details_retrieved += 1
            if n % 25 == 0:
                logger.info("%s: %d/%d details", repo.full_name, n, len(shas))

        result.status = "success"
        if not result.reconciled:
            result.status = "failed"
            result.error = "reconciliation mismatch"
    except (ExtractionError, ValueError, KeyError) as exc:
        result.status = "failed"
        result.error = str(exc)
        logger.error("%s: extraction failed: %s", repo.full_name, exc)
    finally:
        result.requests = client.request_count - start_requests
        result.finished_at = datetime.now(timezone.utc)
    return result


def configure_logging(cfg: PipelineConfig) -> Path:
    cfg.storage.logs_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    log_path = cfg.storage.logs_dir / f"extract_{stamp}.log"
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(), logging.FileHandler(log_path, encoding="utf-8")):
        handler.setFormatter(fmt)
        root.addHandler(handler)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    return log_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extract commits from GitHub.")
    parser.add_argument("--config", help="Optional path to settings.yaml")
    parser.add_argument("--db", help="Optional DuckDB path override for reading watermarks")
    parser.add_argument("--raw-dir", help="Optional raw directory override")
    parser.add_argument(
        "--run-dir-out",
        help="Optional file path where the created run directory path will be written",
    )
    parser.add_argument("--since", help="ISO date/time (backfill start)")
    parser.add_argument("--until", help="ISO date/time (default: now)")
    parser.add_argument("--repo", help="Limit to one 'owner/name'")
    parser.add_argument(
        "--no-store", action="store_true", help="Dry run: do not write raw files"
    )
    parser.add_argument(
        "--ignore-state",
        action="store_true",
        help="Ignore DuckDB pipeline_state watermarks and use initial_window_days",
    )
    args = parser.parse_args(argv)
    cfg = load_config(args.config)
    if args.raw_dir:
        cfg = replace(cfg, storage=replace(cfg.storage, raw_dir=Path(args.raw_dir).resolve()))

    repos = [r for r in cfg.repositories if not args.repo or r.full_name == args.repo]
    if not repos:
        parser.error(f"unknown repository: {args.repo}")

    log_path = configure_logging(cfg)
    token = get_github_token(required=True)
    now = datetime.now(timezone.utc)

    watermarks: dict[str, datetime] = {}
    if not args.since and not args.ignore_state:
        from src.load import get_watermarks

        db_path = Path(args.db) if args.db else cfg.storage.warehouse_path
        watermarks = get_watermarks(db_path)

    repo_windows = {
        r.full_name: resolve_repo_window(
            cfg, args.since, args.until, now, watermarks.get(r.full_name)
        )
        for r in repos
    }
    modes = {w[2] for w in repo_windows.values()}
    run_mode = (
        "backfill"
        if "backfill" in modes
        else ("incremental" if "incremental" in modes else "initial")
    )
    overall_since = min(w[0] for w in repo_windows.values())
    overall_until = max(w[1] for w in repo_windows.values())
    for repo_name, (r_since, r_until, r_mode) in repo_windows.items():
        logger.info(
            "%s window (%s): %s -> %s",
            repo_name, r_mode, iso_z(r_since), iso_z(r_until),
        )

    client = GitHubClient(cfg, token)
    writer = None
    if not args.no_store:
        from src.raw_storage import RawRunWriter  # lazy: avoids circular import

        writer = RawRunWriter(cfg, overall_since, overall_until, mode=run_mode)
        writer.start()
        logger.info("Raw run directory: %s", writer.run_dir)

    results: list[RepoExtraction] = []
    manifest = None
    try:
        for r in repos:
            r_since, r_until, _ = repo_windows[r.full_name]
            results.append(
                extract_repository(
                    client, cfg, r, r_since, r_until, sink=writer.sink if writer else None
                )
            )
    finally:
        if writer is not None:
            manifest = writer.finalize(results, expected_repositories=len(repos))

    print("\nrepository            status   pages commits details dpages    MB  requests  secs")
    for r in results:
        secs = (r.finished_at - r.started_at).total_seconds() if r.started_at and r.finished_at else 0
        print(
            f"{r.repository:<21} {r.status:<8} {r.list_pages:>5} {r.commits_discovered:>7} "
            f"{r.details_retrieved:>7} {r.detail_pages:>6} {r.bytes / 1e6:>5.1f} {r.requests:>9} {secs:>5.0f}"
        )
        if r.error:
            print(f"  error: {r.error}")
    print(f"Log: {log_path}")
    if writer is not None and manifest is not None:
        if args.run_dir_out:
            from src.raw_storage import write_atomic

            write_atomic(
                Path(args.run_dir_out),
                str(writer.run_dir.resolve()).encode("utf-8"),
            )
        print(f"Run: {manifest['run_id']} status={manifest['status']}")
        print(f"Manifest: {writer.manifest_path}")
        return 0 if manifest["status"] == "success" else 1
    return 0 if all(r.status == "success" for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
