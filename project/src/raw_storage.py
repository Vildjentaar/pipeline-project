"""Step 4 — Raw storage and manifest generation (R2).

Stores API response bodies byte-for-byte in a dated, run-specific directory and
writes a ``manifest.json`` describing what was collected. Only runs whose
manifest status is ``success`` may be loaded downstream.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from src.config import PipelineConfig, RepositoryConfig
from src.extract import ApiResponse, RepoExtraction, iso_z

MANIFEST_NAME = "manifest.json"


def write_atomic(path: Path, data: bytes) -> None:
    """Write to a temp file, fsync, then atomically rename into place."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        if tmp.exists():
            tmp.unlink()
        raise


def create_run_dir(raw_root: Path, run_date: date) -> Path:
    """Atomically allocate the next ``run_NNN`` directory for a date."""
    day = raw_root / run_date.isoformat()
    day.mkdir(parents=True, exist_ok=True)
    n = 1
    while True:
        candidate = day / f"run_{n:03d}"
        try:
            candidate.mkdir()
            return candidate
        except FileExistsError:
            n += 1


def load_manifest(run_dir: Path) -> dict[str, Any]:
    return json.loads((Path(run_dir) / MANIFEST_NAME).read_text(encoding="utf-8"))


def is_loadable(run_dir: Path) -> bool:
    path = Path(run_dir) / MANIFEST_NAME
    if not path.exists():
        return False
    try:
        return load_manifest(run_dir).get("status") == "success"
    except (ValueError, OSError):
        return False


def _new_stats() -> dict[str, Any]:
    return {
        "repo_files": 0,
        "list_pages": 0,
        "list_records": 0,
        "detail_files": 0,
        "detail_commits": set(),
        "bytes": 0,
    }


class RawRunWriter:
    def __init__(
        self,
        cfg: PipelineConfig,
        since: datetime,
        until: datetime,
        now: datetime | None = None,
        mode: str = "incremental",
    ) -> None:
        self.cfg = cfg
        self.since = since
        self.until = until
        self.mode = mode
        self.started_at = now or datetime.now(timezone.utc)
        from src.security import restrict_raw_directory

        restrict_raw_directory(cfg.storage.raw_dir)
        self.run_dir = create_run_dir(cfg.storage.raw_dir, self.started_at.date())
        self.run_id = f"{self.started_at.date().isoformat()}/{self.run_dir.name}"
        self.stats: dict[str, dict[str, Any]] = {}
        self.files: list[dict[str, Any]] = []

    @property
    def manifest_path(self) -> Path:
        return self.run_dir / MANIFEST_NAME

    def _rel_run_dir(self) -> str:
        try:
            return self.run_dir.relative_to(self.cfg.project_root).as_posix()
        except ValueError:
            return self.run_dir.as_posix()

    def _base(self, status: str) -> dict[str, Any]:
        api = self.cfg.github_api
        return {
            "manifest_version": 1,
            "run_id": self.run_id,
            "run_dir": self._rel_run_dir(),
            "mode": self.mode,
            "status": status,
            "started_at": iso_z(self.started_at),
            "window": {"since": iso_z(self.since), "until": iso_z(self.until)},
            "config": {
                "initial_window_days": self.cfg.extraction.initial_window_days,
                "overlap_hours": self.cfg.extraction.overlap_hours,
                "per_page": api.per_page,
                "detail_per_page": api.detail_per_page,
            },
        }

    def start(self) -> None:
        manifest = self._base("running")
        manifest["finished_at"] = None
        write_atomic(self.manifest_path, json.dumps(manifest, indent=2).encode("utf-8"))

    def sink(
        self,
        kind: str,
        repo: RepositoryConfig,
        key: str,
        page_index: int,
        response: ApiResponse,
    ) -> None:
        stats = self.stats.setdefault(repo.full_name, _new_stats())
        base = Path(repo.owner) / repo.name
        if kind == "repo":
            rel = base / "repo.json"
            stats["repo_files"] += 1
        elif kind == "commits":
            rel = base / "commits" / f"page_{page_index:04d}.json"
            stats["list_pages"] += 1
            stats["list_records"] += len(response.json())
        elif kind == "commit_detail":
            rel = base / "commit_details" / f"{key}_p{page_index:03d}.json"
            stats["detail_files"] += 1
            stats["detail_commits"].add(key)
        else:
            raise ValueError(f"unknown response kind: {kind}")
        write_atomic(self.run_dir / rel, response.content)
        size = len(response.content)
        stats["bytes"] += size
        self.files.append(
            {
                "path": rel.as_posix(),
                "kind": kind,
                "repository": repo.full_name,
                "bytes": size,
                "sha256": hashlib.sha256(response.content).hexdigest(),
            }
        )

    def _repo_entry(self, res: RepoExtraction) -> dict[str, Any]:
        owner, name = res.repository.split("/", 1)
        s = self.stats.get(res.repository) or _new_stats()
        recon = {
            "pagination_terminated": res.status == "success",
            "stored_repo_metadata_present": s["repo_files"] == 1,
            "details_match_discovered": res.details_retrieved == res.commits_discovered,
            "stored_list_pages_match": s["list_pages"] == res.list_pages,
            "stored_list_records_match": s["list_records"]
            == res.commits_discovered + res.duplicate_shas,
            "stored_details_match": len(s["detail_commits"]) == res.details_retrieved
            and s["detail_files"] == res.detail_pages,
        }
        recon["passed"] = all(recon.values())
        status = res.status
        error = res.error
        if not recon["passed"]:
            status = "failed"
            error = error or "reconciliation failed"
        return {
            "repository": res.repository,
            "owner": owner,
            "name": name,
            "default_branch": res.default_branch,
            "status": status,
            "error": error,
            "window": {"since": iso_z(res.since), "until": iso_z(res.until)},
            "started_at": iso_z(res.started_at) if res.started_at else None,
            "finished_at": iso_z(res.finished_at) if res.finished_at else None,
            "requests": res.requests,
            "list_pages": res.list_pages,
            "commits_discovered": res.commits_discovered,
            "duplicate_shas": res.duplicate_shas,
            "details_retrieved": res.details_retrieved,
            "detail_pages": res.detail_pages,
            "response_bytes": res.bytes,
            "stored": {
                "repo_files": s["repo_files"],
                "list_pages": s["list_pages"],
                "list_records": s["list_records"],
                "detail_files": s["detail_files"],
                "detail_commits": len(s["detail_commits"]),
                "total_files": s["repo_files"] + s["list_pages"] + s["detail_files"],
                "bytes": s["bytes"],
            },
            "reconciliation": recon,
        }

    def finalize(
        self,
        results: list[RepoExtraction],
        expected_repositories: int | None = None,
    ) -> dict[str, Any]:
        for tmp in self.run_dir.rglob("*.tmp"):
            tmp.unlink()
        entries = [self._repo_entry(r) for r in results]
        complete = expected_repositories is None or len(entries) == expected_repositories
        ok = complete and bool(entries) and all(e["status"] == "success" for e in entries)
        manifest = self._base("success" if ok else "failed")
        manifest["finished_at"] = iso_z(datetime.now(timezone.utc))
        manifest["totals"] = {
            "repositories": len(entries),
            "requests": sum(e["requests"] for e in entries),
            "repo_metadata_files": sum(e["stored"]["repo_files"] for e in entries),
            "list_pages": sum(e["list_pages"] for e in entries),
            "detail_pages": sum(e["detail_pages"] for e in entries),
            "commits": sum(e["commits_discovered"] for e in entries),
            "stored_files": len(self.files),
            "stored_files_by_kind": {
                "repo": sum(1 for f in self.files if f["kind"] == "repo"),
                "commits": sum(1 for f in self.files if f["kind"] == "commits"),
                "commit_detail": sum(1 for f in self.files if f["kind"] == "commit_detail"),
            },
            "stored_bytes": sum(f["bytes"] for f in self.files),
        }
        if not complete:
            manifest["error"] = "run ended before all repositories were processed"
        manifest["repositories"] = entries
        manifest["files"] = self.files
        write_atomic(self.manifest_path, json.dumps(manifest, indent=2).encode("utf-8"))
        return manifest
