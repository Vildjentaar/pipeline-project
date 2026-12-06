"""Step 6 — Automated data quality checks and privacy gate (R4, R10).

Executes both SQL checks (``sql/staging/quality_checks.sql``) and Python
checks against DuckDB staging tables and (optionally) a source raw run:

1. Completeness (SQL)
2. Uniqueness (SQL)
3. Format (SQL)
4. Valid range (SQL)
5. Temporal validity (SQL)
6. Reconciliation against manifest & raw commit details (Python + SQL)
7. Patch availability flag accuracy against raw responses (Python + SQL)
8. Schema privacy: no patch-text, commit-message, or contributor-identity columns

A failing mandatory check terminates with a non-zero exit code (1) so
downstream publication and watermark advancement are blocked.

Usage (from ``project/``)::

    python -m src.validate --run-dir data/raw/2026-12-05/run_001
    python -m src.validate --latest
    python -m src.validate                       # SQL + schema privacy checks on full DB
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import duckdb

from src.config import PipelineConfig, load_config
from src.load import connect_db, find_latest_loadable_run
from src.raw_storage import is_loadable, load_manifest

logger = logging.getLogger(__name__)

QUALITY_SQL_PATH = Path("sql/staging/quality_checks.sql")

# Allowed columns that contain a sensitive-sounding substring (only the boolean flag).
ALLOWED_SENSITIVE_COLUMNS = frozenset({"patch_available"})

# Forbidden column names or substrings representing patch text, commit messages,
# or contributor identities (R4, R10).
FORBIDDEN_EXACT_COLUMNS = frozenset(
    {
        "patch",
        "patch_text",
        "diff",
        "message",
        "commit_message",
        "author",
        "committer",
        "email",
        "login",
        "username",
        "user",
        "account",
        "avatar_url",
    }
)
FORBIDDEN_SUBSTRINGS = (
    "patch",
    "message",
    "author",
    "committer",
    "email",
    "login",
    "account",
    "avatar",
)


class ValidationError(Exception):
    """Raised when validation cannot be executed (e.g., missing DB or manifest)."""


@dataclass(frozen=True)
class CheckResult:
    name: str
    target: str
    passed: bool
    violations: int
    details: str


@dataclass(frozen=True)
class ValidationReport:
    db_path: Path
    run_id: str | None
    checks: tuple[CheckResult, ...]

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)

    @property
    def failed_checks(self) -> list[CheckResult]:
        return [c for c in self.checks if not c.passed]


def check_columns_privacy(columns: Iterable[str], target_name: str) -> CheckResult:
    """Verify no patch-text, commit-message, or contributor-identity columns exist."""
    forbidden_found: list[str] = []
    for col in columns:
        lower = col.lower()
        if lower in ALLOWED_SENSITIVE_COLUMNS:
            continue
        if lower in FORBIDDEN_EXACT_COLUMNS or any(
            sub in lower for sub in FORBIDDEN_SUBSTRINGS
        ):
            forbidden_found.append(col)

    if forbidden_found:
        return CheckResult(
            name="schema_privacy",
            target=target_name,
            passed=False,
            violations=len(forbidden_found),
            details=f"Forbidden columns present: {', '.join(sorted(forbidden_found))}",
        )
    return CheckResult(
        name="schema_privacy",
        target=target_name,
        passed=True,
        violations=0,
        details="No patch-text, commit-message, or contributor-identity columns present",
    )


def _run_sql_checks(
    conn: duckdb.DuckDBPyConnection, cfg: PipelineConfig
) -> list[CheckResult]:
    sql = (cfg.project_root / QUALITY_SQL_PATH).read_text(encoding="utf-8")
    rows = conn.execute(sql).fetchall()
    return [
        CheckResult(
            name=str(name),
            target=str(target),
            passed=(int(violations) == 0),
            violations=int(violations),
            details=str(details),
        )
        for name, target, violations, details in rows
    ]


def _run_schema_privacy_checks(
    conn: duckdb.DuckDBPyConnection, tables: Iterable[str]
) -> list[CheckResult]:
    results: list[CheckResult] = []
    for table in tables:
        cols = [row[0] for row in conn.execute(f"DESCRIBE {table}").fetchall()]
        results.append(check_columns_privacy(cols, table))
    return results


def _read_raw_expected(
    run_dir: Path, repo_entry: dict[str, Any]
) -> tuple[set[str], dict[tuple[str, str], bool]]:
    """Read expected unique SHAs and (sha, filename) -> patch_available from raw JSON."""
    owner = str(repo_entry["owner"])
    name = str(repo_entry["name"])
    details_dir = run_dir / owner / name / "commit_details"
    if not details_dir.exists():
        return set(), {}

    pages_by_sha: dict[str, list[tuple[int, Path]]] = {}
    for path in details_dir.glob("*.json"):
        if "_p" not in path.stem:
            continue
        sha_part, page_part = path.stem.rsplit("_p", 1)
        try:
            page_num = int(page_part)
        except ValueError:
            continue
        pages_by_sha.setdefault(sha_part, []).append((page_num, path))

    expected_shas: set[str] = set()
    expected_patches: dict[tuple[str, str], bool] = {}

    for sha in sorted(pages_by_sha):
        ordered_pages = [p for _, p in sorted(pages_by_sha[sha])]
        first_payload = json.loads(ordered_pages[0].read_text(encoding="utf-8"))
        commit_sha = str(first_payload["sha"])
        expected_shas.add(commit_sha)

        for idx, page_path in enumerate(ordered_pages):
            payload = (
                first_payload
                if idx == 0
                else json.loads(page_path.read_text(encoding="utf-8"))
            )
            for f in payload.get("files") or []:
                fname = str(f["filename"])
                patch_val = f.get("patch")
                expected_patches[(commit_sha, fname)] = (
                    isinstance(patch_val, str) and len(patch_val) > 0
                )

    return expected_shas, expected_patches


def _run_raw_reconciliation_and_patch_checks(
    conn: duckdb.DuckDBPyConnection, run_dir: Path
) -> tuple[str, list[CheckResult]]:
    """Verify loaded DB rows reconcile with manifest counts and raw patch flags."""
    if not is_loadable(run_dir):
        raise ValidationError(
            f"Raw run directory is not loadable (missing manifest or status != 'success'): "
            f"{run_dir}"
        )
    manifest = load_manifest(run_dir)
    run_id = str(manifest["run_id"])
    checks: list[CheckResult] = []

    for repo_entry in manifest.get("repositories", []):
        repo = str(repo_entry["repository"])
        manifest_commits = int(repo_entry["commits_discovered"])
        expected_shas, expected_patches = _read_raw_expected(run_dir, repo_entry)

        # 1. Reconciliation: manifest discovered count vs raw details vs DuckDB rows
        if len(expected_shas) != manifest_commits:
            checks.append(
                CheckResult(
                    name="reconciliation",
                    target=f"stg_commits:{repo}",
                    passed=False,
                    violations=abs(len(expected_shas) - manifest_commits),
                    details=(
                        f"Manifest commits_discovered={manifest_commits} disagrees with "
                        f"raw detail files={len(expected_shas)}"
                    ),
                )
            )
        else:
            if expected_shas:
                placeholders = ", ".join(["?"] * len(expected_shas))
                loaded_commits = conn.execute(
                    f"SELECT COUNT(*) FROM stg_commits "
                    f"WHERE repository = ? AND commit_sha IN ({placeholders})",
                    [repo, *sorted(expected_shas)],
                ).fetchone()[0]
            else:
                loaded_commits = 0

            missing_commits = manifest_commits - int(loaded_commits)
            checks.append(
                CheckResult(
                    name="reconciliation",
                    target=f"stg_commits:{repo}",
                    passed=(missing_commits == 0),
                    violations=abs(missing_commits),
                    details=(
                        f"Expected {manifest_commits} commits from manifest, "
                        f"found {loaded_commits} in stg_commits"
                    ),
                )
            )

        # File-level reconciliation & patch_available cross-check
        if expected_shas:
            placeholders = ", ".join(["?"] * len(expected_shas))
            db_file_rows = conn.execute(
                f"SELECT commit_sha, filename, patch_available FROM stg_file_changes "
                f"WHERE repository = ? AND commit_sha IN ({placeholders})",
                [repo, *sorted(expected_shas)],
            ).fetchall()
        else:
            db_file_rows = []

        db_patch_map: dict[tuple[str, str], bool] = {
            (str(sha), str(fname)): bool(flag) for sha, fname, flag in db_file_rows
        }

        expected_keys = set(expected_patches.keys())
        db_keys = set(db_patch_map.keys())
        key_diff = len(expected_keys ^ db_keys)
        checks.append(
            CheckResult(
                name="reconciliation",
                target=f"stg_file_changes:{repo}",
                passed=(key_diff == 0),
                violations=key_diff,
                details=(
                    f"Expected {len(expected_keys)} deduplicated file changes from raw run, "
                    f"found {len(db_keys)} in stg_file_changes"
                ),
            )
        )

        patch_mismatches = sum(
            1
            for key, exp_flag in expected_patches.items()
            if db_patch_map.get(key) is not exp_flag
        )
        checks.append(
            CheckResult(
                name="patch_availability",
                target=f"stg_file_changes:{repo}",
                passed=(patch_mismatches == 0),
                violations=patch_mismatches,
                details=(
                    f"Verified {len(expected_patches)} patch_available flags against raw JSON "
                    f"({patch_mismatches} mismatches)"
                ),
            )
        )

    return run_id, checks


def validate_connection(
    conn: duckdb.DuckDBPyConnection,
    cfg: PipelineConfig,
    db_path: Path,
    run_dir: Path | None = None,
) -> ValidationReport:
    """Run all automated SQL and Python quality checks on an open DuckDB connection."""
    checks: list[CheckResult] = []
    checks.extend(_run_sql_checks(conn, cfg))
    checks.extend(
        _run_schema_privacy_checks(conn, ("stg_commits", "stg_file_changes"))
    )

    run_id: str | None = None
    if run_dir is not None:
        run_id, raw_checks = _run_raw_reconciliation_and_patch_checks(
            conn, Path(run_dir).resolve()
        )
        checks.extend(raw_checks)

    return ValidationReport(
        db_path=db_path,
        run_id=run_id,
        checks=tuple(checks),
    )


def validate_database(
    cfg: PipelineConfig,
    db_path: Path | None = None,
    run_dir: Path | None = None,
) -> ValidationReport:
    """Run all automated SQL and Python quality checks against DuckDB staging."""
    target_db = Path(db_path) if db_path is not None else cfg.storage.warehouse_path
    if not target_db.exists():
        raise ValidationError(f"DuckDB database does not exist: {target_db}")

    conn = connect_db(target_db, read_only=True)
    try:
        return validate_connection(conn, cfg, target_db, run_dir=run_dir)
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run automated data quality checks against DuckDB staging tables."
    )
    parser.add_argument("--config", help="Optional path to settings.yaml")
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--run-dir",
        help="Raw run directory for manifest reconciliation and patch_available checks",
    )
    source.add_argument(
        "--latest",
        action="store_true",
        help="Reconcile against the most recent loadable raw run",
    )
    parser.add_argument("--db", help="Optional DuckDB file path override")
    args = parser.parse_args(argv)
    cfg = load_config(args.config)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        run_dir: Path | None = None
        if args.latest:
            run_dir = find_latest_loadable_run(cfg.storage.raw_dir)
        elif args.run_dir:
            run_dir = Path(args.run_dir)

        report = validate_database(
            cfg=cfg,
            db_path=Path(args.db) if args.db else None,
            run_dir=run_dir,
        )
    except (ValidationError, FileNotFoundError, ValueError, duckdb.Error) as exc:
        logger.error("Validation error: %s", exc)
        return 1

    header = f"Quality validation for {report.db_path}"
    if report.run_id:
        header += f" (run={report.run_id})"
    print(f"\n{header}")
    print("status  check                  target                               violations  details")
    for c in report.checks:
        flag = "PASS" if c.passed else "FAIL"
        print(
            f"{flag:<6}  {c.name:<22} {c.target:<36} {c.violations:>10}  {c.details}"
        )

    passed_count = sum(1 for c in report.checks if c.passed)
    total_count = len(report.checks)
    overall = "PASSED" if report.passed else "FAILED"
    print(f"\nOverall quality gate: {overall} ({passed_count}/{total_count} checks passed)")
    return 0 if report.passed else 1


if __name__ == "__main__":
    sys.exit(main())
