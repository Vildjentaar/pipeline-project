"""Step 5 — DuckDB staging loader and incremental checkpoint state (R3).

Loads validated, loadable raw runs (``manifest.json`` with ``status == "success"``)
into DuckDB operational staging tables (``stg_commits``, ``stg_file_changes``,
``pipeline_state``) with three guarantees:

- Incrementality: per-repository high-water marks drive subsequent extraction windows.
- Idempotency: composite primary keys + upserts prevent duplicate records on re-runs.
- Backfill safety: historical backfill runs never regress or corrupt ``pipeline_state``.

Security policy (R10): patch text, commit messages, and contributor identity fields
are never loaded into DuckDB.

Usage (from ``project/``)::

    python -m src.load --run-dir data/raw/2026-12-05/run_001
    python -m src.load --latest
    python -m src.load --run-dir ... --backfill
    python -m src.load --run-dir ... --no-commit-state
    python -m src.load --run-dir ... --commit-state-only
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from src.config import PipelineConfig, load_config
from src.extract import iso_z, parse_timestamp
from src.raw_storage import is_loadable, load_manifest

logger = logging.getLogger(__name__)

STAGING_SQL_PATH = Path("sql/staging/create_tables.sql")


class LoadError(Exception):
    """Explicit failure during staging load."""


@dataclass
class RepoLoadResult:
    repository: str
    window_since: datetime
    window_until: datetime
    commits_in_run: int
    commits_inserted: int
    commits_updated: int
    files_in_run: int
    files_inserted: int
    files_updated: int
    max_commit_timestamp: datetime | None
    high_water_mark_after: datetime | None = None
    state_updated: bool = False


@dataclass
class RunLoadSummary:
    run_id: str
    run_dir: Path
    db_path: Path
    mode: str
    state_committed: bool
    repositories: list[RepoLoadResult]
    total_stg_commits: int
    total_stg_file_changes: int


def extract_file_extension(filename: str) -> str:
    """Return normalized lowercase extension without dot, or 'none' if absent."""
    ext = Path(filename).suffix.lstrip(".").lower()
    return ext if ext else "none"


def _to_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def connect_db(db_path: Path, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection pinned to UTC for deterministic TIMESTAMPTZ handling."""
    conn = duckdb.connect(str(db_path), read_only=read_only)
    conn.execute("SET TimeZone = 'UTC'")
    return conn


def init_schema(conn: duckdb.DuckDBPyConnection, cfg: PipelineConfig) -> None:
    sql_file = cfg.project_root / STAGING_SQL_PATH
    sql = sql_file.read_text(encoding="utf-8")
    conn.execute(sql)
    # Seamless schema evolution for existing DuckDB files created before Step 12
    conn.execute(
        "ALTER TABLE pipeline_state "
        "ADD COLUMN IF NOT EXISTS last_commit_timestamp TIMESTAMPTZ"
    )


def get_watermarks(db_path: Path) -> dict[str, datetime]:
    """Read per-repository high-water marks from DuckDB ``pipeline_state``."""
    if not db_path.exists():
        return {}
    conn = connect_db(db_path, read_only=True)
    try:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main'"
            ).fetchall()
        }
        if "pipeline_state" not in tables:
            return {}
        rows = conn.execute(
            "SELECT repository, high_water_mark FROM pipeline_state "
            "WHERE high_water_mark IS NOT NULL"
        ).fetchall()
        return {repo: _to_utc(ts) for repo, ts in rows if ts is not None}
    finally:
        conn.close()


def find_latest_loadable_run(raw_dir: Path) -> Path:
    """Find the most recent raw run directory whose manifest status is 'success'."""
    if not raw_dir.exists():
        raise LoadError(f"Raw directory does not exist: {raw_dir}")
    candidates: list[Path] = []
    for day_dir in sorted(raw_dir.iterdir(), reverse=True):
        if not day_dir.is_dir() or day_dir.name.startswith("_"):
            continue
        for run_dir in sorted(day_dir.iterdir(), reverse=True):
            if run_dir.is_dir() and run_dir.name.startswith("run_"):
                if is_loadable(run_dir):
                    candidates.append(run_dir)
    if not candidates:
        raise LoadError(f"No loadable (status='success') raw runs found in {raw_dir}")
    return candidates[0]


def _read_repo_metadata(
    run_dir: Path, owner: str, name: str, cfg: PipelineConfig
) -> tuple[str | None, str | None]:
    repo_json = run_dir / owner / name / "repo.json"
    default_branch = None
    primary_language = None
    if repo_json.exists():
        data = json.loads(repo_json.read_text(encoding="utf-8"))
        default_branch = data.get("default_branch")
        primary_language = data.get("language")
    if not primary_language:
        full_name = f"{owner}/{name}"
        for r in cfg.repositories:
            if r.full_name == full_name:
                primary_language = r.primary_language
                break
    return default_branch, primary_language


def _parse_repo_raw_files(
    run_dir: Path,
    repo_entry: dict[str, Any],
    run_id: str,
    loaded_at: datetime,
    cfg: PipelineConfig,
) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]], datetime | None]:
    """Parse commit detail pages into staging tuples (excluding patch text and PII)."""
    repository = repo_entry["repository"]
    owner = repo_entry["owner"]
    name = repo_entry["name"]
    default_branch, primary_language = _read_repo_metadata(run_dir, owner, name, cfg)
    if not default_branch:
        default_branch = repo_entry.get("default_branch")

    details_dir = run_dir / owner / name / "commit_details"
    if not details_dir.exists():
        return [], [], None

    pages_by_sha: dict[str, list[tuple[int, Path]]] = {}
    for path in details_dir.glob("*.json"):
        stem = path.stem
        if "_p" not in stem:
            continue
        sha_part, page_part = stem.rsplit("_p", 1)
        try:
            page_num = int(page_part)
        except ValueError:
            continue
        pages_by_sha.setdefault(sha_part, []).append((page_num, path))

    commit_rows: list[tuple[Any, ...]] = []
    file_rows: list[tuple[Any, ...]] = []
    max_commit_ts: datetime | None = None

    for sha in sorted(pages_by_sha):
        ordered_pages = [p for _, p in sorted(pages_by_sha[sha])]
        first_payload = json.loads(ordered_pages[0].read_text(encoding="utf-8"))
        commit_sha = str(first_payload["sha"])
        commit_meta = first_payload["commit"]
        raw_ts = (
            (commit_meta.get("committer") or {}).get("date")
            or (commit_meta.get("author") or {}).get("date")
        )
        if not raw_ts:
            raise LoadError(f"Missing commit timestamp for {repository}@{commit_sha}")
        commit_ts = parse_timestamp(str(raw_ts))
        commit_date = commit_ts.date()
        commit_month = commit_ts.strftime("%Y-%m")
        parent_count = len(first_payload.get("parents") or [])
        stats = first_payload.get("stats") or {}

        if max_commit_ts is None or commit_ts > max_commit_ts:
            max_commit_ts = commit_ts

        # Merge files across all detail pages for this commit, deduplicating by filename
        deduped_files: dict[str, dict[str, Any]] = {}
        for page_path in ordered_pages:
            payload = (
                first_payload
                if page_path == ordered_pages[0]
                else json.loads(page_path.read_text(encoding="utf-8"))
            )
            for f in payload.get("files") or []:
                fname = str(f["filename"])
                deduped_files[fname] = f

        sum_add = 0
        sum_del = 0
        sum_chg = 0
        for fname, f in deduped_files.items():
            additions = int(f.get("additions", 0))
            deletions = int(f.get("deletions", 0))
            changes = int(f.get("changes", 0))
            sum_add += additions
            sum_del += deletions
            sum_chg += changes
            # Retain ONLY boolean patch availability; never store patch text (R10)
            patch_val = f.get("patch")
            patch_available = isinstance(patch_val, str) and len(patch_val) > 0
            file_rows.append(
                (
                    repository,
                    commit_sha,
                    commit_ts,
                    commit_date,
                    commit_month,
                    fname,
                    extract_file_extension(fname),
                    str(f.get("status", "unknown")),
                    additions,
                    deletions,
                    changes,
                    patch_available,
                    run_id,
                    loaded_at,
                )
            )

        total_add = int(stats["additions"]) if "additions" in stats else sum_add
        total_del = int(stats["deletions"]) if "deletions" in stats else sum_del
        total_chg = int(stats["total"]) if "total" in stats else sum_chg

        commit_rows.append(
            (
                repository,
                commit_sha,
                default_branch,
                primary_language,
                commit_ts,
                commit_date,
                commit_month,
                parent_count,
                len(deduped_files),
                total_add,
                total_del,
                total_chg,
                run_id,
                loaded_at,
            )
        )

    return commit_rows, file_rows, max_commit_ts


_UPSERT_COMMITS_SQL = """
INSERT INTO stg_commits (
    repository, commit_sha, default_branch, primary_language,
    commit_timestamp, commit_date, commit_month, parent_count,
    files_changed, total_additions, total_deletions, total_changes,
    run_id, loaded_at
)
SELECT
    repository, commit_sha, default_branch, primary_language,
    commit_timestamp, commit_date, commit_month, parent_count,
    files_changed, total_additions, total_deletions, total_changes,
    run_id, loaded_at
FROM _tmp_commits
ON CONFLICT (repository, commit_sha) DO UPDATE SET
    default_branch   = EXCLUDED.default_branch,
    primary_language = EXCLUDED.primary_language,
    commit_timestamp = EXCLUDED.commit_timestamp,
    commit_date      = EXCLUDED.commit_date,
    commit_month     = EXCLUDED.commit_month,
    parent_count     = EXCLUDED.parent_count,
    files_changed    = EXCLUDED.files_changed,
    total_additions  = EXCLUDED.total_additions,
    total_deletions  = EXCLUDED.total_deletions,
    total_changes    = EXCLUDED.total_changes,
    run_id           = EXCLUDED.run_id,
    loaded_at        = EXCLUDED.loaded_at
"""

_UPSERT_FILES_SQL = """
INSERT INTO stg_file_changes (
    repository, commit_sha, commit_timestamp, commit_date, commit_month,
    filename, file_extension, status, additions, deletions, changes,
    patch_available, run_id, loaded_at
)
SELECT
    repository, commit_sha, commit_timestamp, commit_date, commit_month,
    filename, file_extension, status, additions, deletions, changes,
    patch_available, run_id, loaded_at
FROM _tmp_file_changes
ON CONFLICT (repository, commit_sha, filename) DO UPDATE SET
    commit_timestamp = EXCLUDED.commit_timestamp,
    commit_date      = EXCLUDED.commit_date,
    commit_month     = EXCLUDED.commit_month,
    file_extension   = EXCLUDED.file_extension,
    status           = EXCLUDED.status,
    additions        = EXCLUDED.additions,
    deletions        = EXCLUDED.deletions,
    changes          = EXCLUDED.changes,
    patch_available  = EXCLUDED.patch_available,
    run_id           = EXCLUDED.run_id,
    loaded_at        = EXCLUDED.loaded_at
"""


def _bulk_upsert(
    conn: duckdb.DuckDBPyConnection,
    temp_name: str,
    target_table: str,
    rows: list[tuple[Any, ...]],
    upsert_sql: str,
) -> None:
    """Stage rows into an unindexed temp table, then run a single set-based upsert."""
    if not rows:
        return
    conn.execute(f"CREATE OR REPLACE TEMP TABLE {temp_name} AS SELECT * FROM {target_table} LIMIT 0")
    placeholders = ", ".join(["?"] * len(rows[0]))
    conn.executemany(f"INSERT INTO {temp_name} VALUES ({placeholders})", rows)
    conn.execute(upsert_sql)
    conn.execute(f"DROP TABLE {temp_name}")

_UPSERT_STATE_SQL = """
INSERT INTO pipeline_state (
    repository, high_water_mark, last_commit_timestamp,
    last_window_since, last_window_until,
    last_run_id, last_status, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (repository) DO UPDATE SET
    high_water_mark       = EXCLUDED.high_water_mark,
    last_commit_timestamp = EXCLUDED.last_commit_timestamp,
    last_window_since     = EXCLUDED.last_window_since,
    last_window_until     = EXCLUDED.last_window_until,
    last_run_id           = EXCLUDED.last_run_id,
    last_status           = EXCLUDED.last_status,
    updated_at            = EXCLUDED.updated_at
"""


def advance_watermarks(
    conn: duckdb.DuckDBPyConnection,
    repo_results: list[RepoLoadResult],
    run_id: str,
    backfill: bool = False,
    now: datetime | None = None,
) -> None:
    """Monotonically advance per-repository high-water marks in ``pipeline_state``.

    Semantics:
    - ``high_water_mark`` tracks ``window_until`` strictly (never advancing past
      the validated extraction window even if a commit carries minor forward
      clock skew), so quiet/inactive repositories or overlap-only runs still
      advance without triggering ever-growing windows or creating gaps.
    - ``last_commit_timestamp`` records the latest observed commit timestamp
      (including any forward-skewed timestamps) for observability.
    - Gap prevention: non-backfill advancement requires ``window_since <=
      existing_high_water_mark`` so an unprocessed interval is never skipped.
    - Backfill runs never modify ``pipeline_state``.
    """
    updated_at = now or datetime.now(timezone.utc)
    for res in repo_results:
        existing = conn.execute(
            "SELECT high_water_mark, last_commit_timestamp, last_window_until "
            "FROM pipeline_state WHERE repository = ?",
            [res.repository],
        ).fetchone()
        existing_hwm = _to_utc(existing[0]) if existing else None
        existing_commit_ts = _to_utc(existing[1]) if existing else None

        if backfill:
            res.high_water_mark_after = existing_hwm
            res.state_updated = False
            continue

        if existing_hwm is not None and res.window_since > existing_hwm:
            raise LoadError(
                f"Cannot advance watermark for {res.repository} across unprocessed gap: "
                f"existing high_water_mark={iso_z(existing_hwm)} < "
                f"window_since={iso_z(res.window_since)}"
            )

        candidate_hwm = res.window_until

        # Monotonic guard: reprocessed or older runs never regress an existing HWM
        if existing_hwm is not None and candidate_hwm <= existing_hwm:
            res.high_water_mark_after = existing_hwm
            res.state_updated = False
            continue

        new_commit_ts = res.max_commit_timestamp
        if existing_commit_ts is not None and (
            new_commit_ts is None or existing_commit_ts > new_commit_ts
        ):
            new_commit_ts = existing_commit_ts

        conn.execute(
            _UPSERT_STATE_SQL,
            [
                res.repository,
                candidate_hwm,
                new_commit_ts,
                res.window_since,
                candidate_hwm,
                run_id,
                "success",
                updated_at,
            ],
        )
        res.high_water_mark_after = candidate_hwm
        res.state_updated = True


def purge_run_records(db_path: Path, run_id: str) -> tuple[int, int]:
    """Explicit recovery helper: delete staging rows tagged with ``run_id``."""
    target_db = Path(db_path)
    if not target_db.exists():
        raise LoadError(f"DuckDB database does not exist: {target_db}")
    conn = connect_db(target_db)
    try:
        conn.begin()
        try:
            files_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM stg_file_changes WHERE run_id = ?", [run_id]
                ).fetchone()[0]
            )
            commits_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM stg_commits WHERE run_id = ?", [run_id]
                ).fetchone()[0]
            )
            conn.execute("DELETE FROM stg_file_changes WHERE run_id = ?", [run_id])
            conn.execute("DELETE FROM stg_commits WHERE run_id = ?", [run_id])
            conn.commit()
            return commits_cnt, files_cnt
        except BaseException:
            conn.rollback()
            raise
    finally:
        conn.close()


def load_run(
    run_dir: Path,
    cfg: PipelineConfig,
    db_path: Path | None = None,
    backfill: bool | None = None,
    commit_state: bool = True,
    validate: bool = False,
    now: datetime | None = None,
) -> RunLoadSummary:
    """Load one complete raw run directory into DuckDB staging tables."""
    run_dir = Path(run_dir).resolve()
    if not is_loadable(run_dir):
        raise LoadError(
            f"Run directory is not loadable (missing manifest or status != 'success'): "
            f"{run_dir}"
        )

    manifest = load_manifest(run_dir)
    run_id = str(manifest["run_id"])
    manifest_mode = str(manifest.get("mode", "incremental"))
    is_backfill = (
        backfill if backfill is not None else (manifest_mode == "backfill")
    )

    target_db = Path(db_path) if db_path is not None else cfg.storage.warehouse_path
    target_db.parent.mkdir(parents=True, exist_ok=True)
    loaded_at = now or datetime.now(timezone.utc)

    conn = connect_db(target_db)
    try:
        init_schema(conn, cfg)
        conn.begin()
        try:
            repo_results: list[RepoLoadResult] = []
            for repo_entry in manifest.get("repositories", []):
                repository = str(repo_entry["repository"])
                if repo_entry.get("status") != "success":
                    raise LoadError(
                        f"Repository {repository} in run {run_id} has status "
                        f"{repo_entry.get('status')!r}; aborting load."
                    )

                window_since = parse_timestamp(str(repo_entry["window"]["since"]))
                window_until = parse_timestamp(str(repo_entry["window"]["until"]))

                commits_before = conn.execute(
                    "SELECT COUNT(*) FROM stg_commits WHERE repository = ?",
                    [repository],
                ).fetchone()[0]
                files_before = conn.execute(
                    "SELECT COUNT(*) FROM stg_file_changes WHERE repository = ?",
                    [repository],
                ).fetchone()[0]

                commit_rows, file_rows, max_ts = _parse_repo_raw_files(
                    run_dir, repo_entry, run_id, loaded_at, cfg
                )

                _bulk_upsert(
                    conn, "_tmp_commits", "stg_commits", commit_rows, _UPSERT_COMMITS_SQL
                )
                _bulk_upsert(
                    conn, "_tmp_file_changes", "stg_file_changes", file_rows, _UPSERT_FILES_SQL
                )

                commits_after = conn.execute(
                    "SELECT COUNT(*) FROM stg_commits WHERE repository = ?",
                    [repository],
                ).fetchone()[0]
                files_after = conn.execute(
                    "SELECT COUNT(*) FROM stg_file_changes WHERE repository = ?",
                    [repository],
                ).fetchone()[0]

                commits_inserted = commits_after - commits_before
                files_inserted = files_after - files_before

                repo_results.append(
                    RepoLoadResult(
                        repository=repository,
                        window_since=window_since,
                        window_until=window_until,
                        commits_in_run=len(commit_rows),
                        commits_inserted=commits_inserted,
                        commits_updated=len(commit_rows) - commits_inserted,
                        files_in_run=len(file_rows),
                        files_inserted=files_inserted,
                        files_updated=len(file_rows) - files_inserted,
                        max_commit_timestamp=max_ts,
                    )
                )

            if validate:
                from src.validate import validate_connection

                val_report = validate_connection(conn, cfg, target_db, run_dir=run_dir)
                if not val_report.passed:
                    failed_desc = ", ".join(
                        f"{c.name}({c.target}:{c.violations})"
                        for c in val_report.failed_checks
                    )
                    raise LoadError(
                        f"Quality validation failed during transactional load "
                        f"(rolling back): {failed_desc}"
                    )

            if commit_state:
                advance_watermarks(
                    conn, repo_results, run_id, backfill=is_backfill, now=loaded_at
                )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise

        total_commits = conn.execute("SELECT COUNT(*) FROM stg_commits").fetchone()[0]
        total_files = conn.execute("SELECT COUNT(*) FROM stg_file_changes").fetchone()[0]
        return RunLoadSummary(
            run_id=run_id,
            run_dir=run_dir,
            db_path=target_db,
            mode="backfill" if is_backfill else manifest_mode,
            state_committed=commit_state and not is_backfill,
            repositories=repo_results,
            total_stg_commits=total_commits,
            total_stg_file_changes=total_files,
        )
    finally:
        conn.close()


def commit_run_watermarks(
    run_dir: Path,
    cfg: PipelineConfig,
    db_path: Path | None = None,
    backfill: bool | None = None,
    now: datetime | None = None,
) -> list[RepoLoadResult]:
    """Advance ``pipeline_state`` watermarks for a previously loaded, validated run.

    Designed to be called ONLY after ``src.validate`` passes so a failing
    quality gate can never advance high-water marks.
    """
    run_dir = Path(run_dir).resolve()
    if not is_loadable(run_dir):
        raise LoadError(
            f"Run directory is not loadable (missing manifest or status != 'success'): "
            f"{run_dir}"
        )

    manifest = load_manifest(run_dir)
    run_id = str(manifest["run_id"])
    manifest_mode = str(manifest.get("mode", "incremental"))
    is_backfill = (
        backfill if backfill is not None else (manifest_mode == "backfill")
    )

    target_db = Path(db_path) if db_path is not None else cfg.storage.warehouse_path
    if not target_db.exists():
        raise LoadError(f"DuckDB database does not exist: {target_db}")

    committed_at = now or datetime.now(timezone.utc)
    repo_results: list[RepoLoadResult] = []
    for repo_entry in manifest.get("repositories", []):
        repository = str(repo_entry["repository"])
        window_since = parse_timestamp(str(repo_entry["window"]["since"]))
        window_until = parse_timestamp(str(repo_entry["window"]["until"]))
        commit_rows, file_rows, max_ts = _parse_repo_raw_files(
            run_dir, repo_entry, run_id, committed_at, cfg
        )
        repo_results.append(
            RepoLoadResult(
                repository=repository,
                window_since=window_since,
                window_until=window_until,
                commits_in_run=len(commit_rows),
                commits_inserted=0,
                commits_updated=0,
                files_in_run=len(file_rows),
                files_inserted=0,
                files_updated=0,
                max_commit_timestamp=max_ts,
            )
        )

    conn = connect_db(target_db)
    try:
        init_schema(conn, cfg)
        conn.begin()
        try:
            advance_watermarks(
                conn, repo_results, run_id, backfill=is_backfill, now=committed_at
            )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
    finally:
        conn.close()
    return repo_results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Load a validated raw GitHub extraction run into DuckDB staging."
    )
    parser.add_argument("--config", help="Optional path to settings.yaml")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--run-dir", help="Path to a raw run directory (containing manifest.json)")
    source.add_argument(
        "--latest", action="store_true", help="Load the most recent loadable raw run"
    )
    source.add_argument(
        "--purge-run",
        metavar="RUN_ID",
        help="Explicit recovery: delete staging rows tagged with RUN_ID (e.g., 2026-12-06/run_001)",
    )
    parser.add_argument("--db", help="Optional DuckDB file path override")
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="Treat as historical backfill (do not modify pipeline_state high-water marks)",
    )
    parser.add_argument(
        "--validate",
        action="store_true",
        help="Run mandatory quality & privacy checks inside the load transaction and roll back on failure",
    )
    state_mode = parser.add_mutually_exclusive_group()
    state_mode.add_argument(
        "--no-commit-state",
        action="store_true",
        help="Load staging tables without advancing pipeline_state (for gated validation)",
    )
    state_mode.add_argument(
        "--commit-state-only",
        action="store_true",
        help="Advance pipeline_state watermarks only (run after src.validate passes)",
    )
    args = parser.parse_args(argv)
    cfg = load_config(args.config)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        db_override = Path(args.db) if args.db else None
        if args.purge_run:
            target_db = db_override or cfg.storage.warehouse_path
            purged_commits, purged_files = purge_run_records(target_db, args.purge_run)
            print(
                f"Purged run {args.purge_run} from {target_db}: "
                f"commits={purged_commits}, file_changes={purged_files}"
            )
            return 0

        run_dir = (
            find_latest_loadable_run(cfg.storage.raw_dir)
            if args.latest
            else Path(args.run_dir)
        )
        if args.commit_state_only:
            results = commit_run_watermarks(
                run_dir=run_dir,
                cfg=cfg,
                db_path=db_override,
                backfill=True if args.backfill else None,
            )
            print(f"\nCommitted watermarks for {run_dir}:")
            for r in results:
                hwm = iso_z(r.high_water_mark_after) if r.high_water_mark_after else "-"
                state_flag = "adv" if r.state_updated else "kept"
                print(f"  {r.repository:<21} state={state_flag:<5} high_water_mark={hwm}")
            return 0

        summary = load_run(
            run_dir=run_dir,
            cfg=cfg,
            db_path=db_override,
            backfill=True if args.backfill else None,
            commit_state=not args.no_commit_state,
            validate=args.validate,
        )
    except (LoadError, FileNotFoundError, ValueError) as exc:
        logger.error("Load failed: %s", exc)
        return 1

    print(f"\nLoaded run {summary.run_id} into {summary.db_path} (mode={summary.mode})")
    print(
        "repository            commits(new/upd)  files(new/upd)   state  high_water_mark"
    )
    for r in summary.repositories:
        hwm = iso_z(r.high_water_mark_after) if r.high_water_mark_after else "-"
        state_flag = "adv" if r.state_updated else "kept"
        print(
            f"{r.repository:<21} {r.commits_in_run:>4} ({r.commits_inserted:>3}/{r.commits_updated:<3})  "
            f"{r.files_in_run:>5} ({r.files_inserted:>4}/{r.files_updated:<4})  "
            f"{state_flag:<6} {hwm}"
        )
    print(
        f"Totals in DuckDB: stg_commits={summary.total_stg_commits}, "
        f"stg_file_changes={summary.total_stg_file_changes}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
