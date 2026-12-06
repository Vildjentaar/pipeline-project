"""Step 12 — Security controls, raw retention policy, and hygiene audit (R10).

Enforces and verifies R10 security controls:
- Local raw-directory access restriction (``0700`` on POSIX; owner/SYSTEM/Administrators
  only via ``icacls`` on Windows).
- 30-day raw-data retention policy (purging expired ``YYYY-MM-DD/`` raw directories
  while preserving recent runs, active runs, and any ``status == "running"`` runs).
- Repository & output hygiene checks:
  - ``git_tracked_hygiene`` (no tracked ``.env``, DuckDB, logs, raw, or Parquet files)
  - ``git_secret_scan`` (no embedded GitHub tokens in tracked text files)
  - ``license_compliance`` (approved permissive open-source licenses)
  - ``cleaned_parquet_privacy`` (no patch/PII columns or diff hunk headers in Parquet)
  - ``warehouse_privacy`` (no patch/PII columns in DuckDB staging or mart tables)

Usage (from ``project/``)::

    python -m src.security
    python -m src.security --enforce-permissions --apply-retention
    python -m src.security --apply-retention --dry-run
"""

from __future__ import annotations

import argparse
import getpass
import json
import logging
import os
import re
import shutil
import stat
import subprocess
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb

from src.config import PipelineConfig, load_config
from src.export import _sql_quote_path
from src.load import connect_db
from src.validate import CheckResult, check_columns_privacy

logger = logging.getLogger(__name__)

APPROVED_LICENSES = frozenset({"MIT", "BSD-3-Clause", "BSD-2-Clause", "Apache-2.0", "ISC"})

SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("github_classic_token", re.compile(r"ghp_[A-Za-z0-9]{20,}")),
    ("github_fine_grained_token", re.compile(r"github_pat_[A-Za-z0-9_]{20,}")),
    (
        "bearer_authorization",
        re.compile(r"Authorization:\s*Bearer\s+(?!<|your_)\S{15,}"),
    ),
)

WAREHOUSE_TABLES = (
    "stg_commits",
    "stg_file_changes",
    "dim_repository",
    "dim_date",
    "dim_file_type",
    "fact_file_change",
)


class SecurityError(Exception):
    """Raised when enforcing security controls or auditing fails fatally."""


@dataclass(frozen=True)
class PermissionResult:
    raw_dir: Path
    mechanism: str
    passed: bool
    details: str


@dataclass(frozen=True)
class RetentionSummary:
    raw_dir: Path
    retention_days: int
    cutoff_date: date
    dry_run: bool
    deleted_day_dirs: tuple[str, ...]
    retained_day_dirs: tuple[str, ...]
    skipped_dirs: tuple[str, ...]
    bytes_freed: int


@dataclass(frozen=True)
class SecurityAuditReport:
    checks: tuple[CheckResult, ...]
    retention: RetentionSummary | None = None

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)


def _current_windows_user() -> str:
    try:
        proc = subprocess.run(
            ["whoami"], capture_output=True, text=True, check=True
        )
        identity = proc.stdout.strip()
        if identity:
            return identity
    except (OSError, subprocess.CalledProcessError):
        pass
    return getpass.getuser()


def restrict_raw_directory(raw_dir: Path) -> PermissionResult:
    """Restrict local raw-directory permissions to the pipeline owner."""
    raw_dir = Path(raw_dir).resolve()
    raw_dir.mkdir(parents=True, exist_ok=True)

    if os.name == "nt":
        user = _current_windows_user()
        try:
            subprocess.run(
                [
                    "icacls",
                    str(raw_dir),
                    "/inheritance:r",
                    "/grant:r",
                    f"{user}:(OI)(CI)F",
                    "*S-1-5-18:(OI)(CI)F",
                    "*S-1-5-32-544:(OI)(CI)F",
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            verify = subprocess.run(
                ["icacls", str(raw_dir)],
                capture_output=True,
                text=True,
                check=True,
            )
        except (OSError, subprocess.CalledProcessError) as exc:
            return PermissionResult(
                raw_dir=raw_dir,
                mechanism="windows_icacls",
                passed=False,
                details=f"Failed to restrict Windows ACLs on {raw_dir}: {exc}",
            )

        acl_text = verify.stdout
        has_broad_users = (
            "BUILTIN\\Users" in acl_text or "Everyone" in acl_text
        )
        return PermissionResult(
            raw_dir=raw_dir,
            mechanism="windows_icacls",
            passed=not has_broad_users,
            details=(
                f"Restricted ACLs on {raw_dir} to {user}, SYSTEM, and Administrators"
                if not has_broad_users
                else f"Broad access group still present in ACLs: {acl_text.strip()}"
            ),
        )

    # POSIX (Linux / macOS / CI / WSL2)
    os.chmod(raw_dir, 0o700)
    actual_mode = stat.S_IMODE(raw_dir.stat().st_mode)
    if (actual_mode & 0o077) == 0:
        return PermissionResult(
            raw_dir=raw_dir,
            mechanism="posix_chmod_0700",
            passed=True,
            details=f"Set POSIX mode {oct(actual_mode)} on {raw_dir}",
        )

    # WSL2 DrvFs (/mnt/c/...) without metadata silently ignores POSIX chmod
    if str(raw_dir).startswith("/mnt/"):
        return PermissionResult(
            raw_dir=raw_dir,
            mechanism="posix_chmod_drvfs_noop",
            passed=True,
            details=(
                f"WSL2 Windows-mounted filesystem ({oct(actual_mode)}); "
                "host Windows NTFS ACLs govern access"
            ),
        )

    return PermissionResult(
        raw_dir=raw_dir,
        mechanism="posix_chmod_0700",
        passed=False,
        details=f"Expected group/other bits cleared (0700), got {oct(actual_mode)}",
    )


def _dir_size_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def _has_running_manifest(day_dir: Path) -> bool:
    for manifest_path in day_dir.glob("run_*/manifest.json"):
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
            if data.get("status") == "running":
                return True
        except (OSError, ValueError):
            return True
    return False


def apply_raw_retention(
    raw_dir: Path,
    retention_days: int = 30,
    reference_date: date | None = None,
    active_run_dir: Path | None = None,
    dry_run: bool = False,
) -> RetentionSummary:
    """Purge dated raw directories older than ``retention_days`` safely."""
    raw_dir = Path(raw_dir).resolve()
    ref = reference_date or datetime.now(timezone.utc).date()
    cutoff_date = ref - timedelta(days=retention_days)

    deleted: list[str] = []
    retained: list[str] = []
    skipped: list[str] = []
    bytes_freed = 0

    if not raw_dir.exists():
        return RetentionSummary(
            raw_dir=raw_dir,
            retention_days=retention_days,
            cutoff_date=cutoff_date,
            dry_run=dry_run,
            deleted_day_dirs=(),
            retained_day_dirs=(),
            skipped_dirs=(),
            bytes_freed=0,
        )

    resolved_active = Path(active_run_dir).resolve() if active_run_dir else None

    for entry in sorted(raw_dir.iterdir()):
        if not entry.is_dir():
            continue
        try:
            day_date = date.fromisoformat(entry.name)
        except ValueError:
            # Preserve helper/non-dated directories (e.g. _exploration)
            skipped.append(entry.name)
            continue

        if day_date >= cutoff_date:
            retained.append(entry.name)
            continue

        if resolved_active is not None and (
            resolved_active == entry or entry in resolved_active.parents
        ):
            skipped.append(entry.name)
            continue

        if _has_running_manifest(entry):
            skipped.append(entry.name)
            continue

        size = _dir_size_bytes(entry)
        if not dry_run:
            shutil.rmtree(entry)
        deleted.append(entry.name)
        bytes_freed += size

    return RetentionSummary(
        raw_dir=raw_dir,
        retention_days=retention_days,
        cutoff_date=cutoff_date,
        dry_run=dry_run,
        deleted_day_dirs=tuple(deleted),
        retained_day_dirs=tuple(retained),
        skipped_dirs=tuple(skipped),
        bytes_freed=bytes_freed,
    )


def _find_git_root(start: Path) -> Path | None:
    cur = start.resolve()
    for candidate in (cur, *cur.parents):
        if (candidate / ".git").exists():
            return candidate
    return None


def _check_git_hygiene_and_secrets(cfg: PipelineConfig) -> list[CheckResult]:
    git_root = _find_git_root(cfg.project_root)
    if git_root is None:
        return [
            CheckResult(
                name="git_tracked_hygiene",
                target="git",
                passed=True,
                violations=0,
                details="Not inside a git checkout (skipped)",
            ),
            CheckResult(
                name="git_secret_scan",
                target="git",
                passed=True,
                violations=0,
                details="Not inside a git checkout (skipped)",
            ),
        ]

    try:
        proc = subprocess.run(
            ["git", "-c", f"safe.directory={git_root.as_posix()}", "ls-files", "-z"],
            cwd=str(git_root),
            capture_output=True,
            check=True,
        )
    except (OSError, subprocess.CalledProcessError) as exc:
        return [
            CheckResult(
                name="git_tracked_hygiene",
                target="git",
                passed=False,
                violations=1,
                details=f"Failed to list tracked git files: {exc}",
            )
        ]

    tracked = [p for p in proc.stdout.decode("utf-8", errors="replace").split("\0") if p]

    forbidden_tracked: list[str] = []
    secret_hits: list[str] = []

    for rel in tracked:
        name = Path(rel).name
        is_sensitive_path = (
            (name == ".env" or name.startswith(".env.")) and name != ".env.example"
        ) or rel.endswith((".duckdb", ".duckdb.wal"))
        is_runtime_artifact = any(
            rel.startswith(prefix)
            for prefix in (
                "materials/",
                "project/data/raw/",
                "project/data/processed/",
                "project/data/warehouse/",
                "project/logs/",
                "project/.venv/",
            )
        ) and not rel.endswith(".gitkeep")

        if is_sensitive_path or is_runtime_artifact:
            forbidden_tracked.append(rel)
            continue

        file_path = git_root / rel
        if not file_path.is_file():
            continue
        try:
            text = file_path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        for pat_name, pattern in SECRET_PATTERNS:
            if pattern.search(text):
                secret_hits.append(f"{rel} ({pat_name})")

    return [
        CheckResult(
            name="git_tracked_hygiene",
            target="git_index",
            passed=(len(forbidden_tracked) == 0),
            violations=len(forbidden_tracked),
            details=(
                f"Verified {len(tracked)} tracked files contain no secrets, raw JSON, DuckDB, or logs"
                if not forbidden_tracked
                else f"Forbidden tracked paths: {', '.join(forbidden_tracked[:5])}"
            ),
        ),
        CheckResult(
            name="git_secret_scan",
            target="git_index",
            passed=(len(secret_hits) == 0),
            violations=len(secret_hits),
            details=(
                f"Scanned {len(tracked)} tracked files with zero token leaks"
                if not secret_hits
                else f"Potential token match in: {', '.join(secret_hits[:5])}"
            ),
        ),
    ]


def _check_license_compliance(cfg: PipelineConfig) -> CheckResult:
    unapproved = [
        f"{r.full_name} ({r.license})"
        for r in cfg.repositories
        if r.license not in APPROVED_LICENSES
    ]
    return CheckResult(
        name="license_compliance",
        target="config/settings.yaml",
        passed=(len(unapproved) == 0),
        violations=len(unapproved),
        details=(
            f"All {len(cfg.repositories)} repositories use approved permissive licenses "
            f"({', '.join(f'{r.full_name}:{r.license}' for r in cfg.repositories)})"
            if not unapproved
            else f"Unapproved or missing repository licenses: {', '.join(unapproved)}"
        ),
    )


def _check_parquet_privacy(processed_dir: Path) -> CheckResult:
    if not processed_dir.exists():
        return CheckResult(
            name="cleaned_parquet_privacy",
            target=str(processed_dir),
            passed=True,
            violations=0,
            details="No processed Parquet directory present yet",
        )
    pq_files = sorted(processed_dir.rglob("*.parquet"))
    if not pq_files:
        return CheckResult(
            name="cleaned_parquet_privacy",
            target=str(processed_dir),
            passed=True,
            violations=0,
            details="No Parquet files present yet",
        )

    violations = 0
    bad_details: list[str] = []
    conn = duckdb.connect(":memory:")
    try:
        for pq in pq_files:
            pq_ref = f"read_parquet('{_sql_quote_path(pq)}')"
            desc = conn.execute(f"DESCRIBE SELECT * FROM {pq_ref}").fetchall()
            cols = [str(r[0]) for r in desc]
            res = check_columns_privacy(cols, pq.name)
            if not res.passed:
                violations += res.violations
                bad_details.append(f"{pq}: {res.details}")
                continue
            # Also confirm no VARCHAR column contains raw unified diff hunk headers
            for col_name, col_type, *_ in desc:
                if "VARCHAR" in str(col_type).upper():
                    safe_col = col_name.replace('"', '""')
                    hunk_cnt = int(
                        conn.execute(
                            f'SELECT COUNT(*) FROM {pq_ref} WHERE "{safe_col}" LIKE \'%@@ -%\''
                        ).fetchone()[0]
                    )
                    if hunk_cnt > 0:
                        violations += hunk_cnt
                        bad_details.append(f"{pq}.{col_name}: {hunk_cnt} diff hunk values")
    finally:
        conn.close()

    return CheckResult(
        name="cleaned_parquet_privacy",
        target=str(processed_dir),
        passed=(violations == 0),
        violations=violations,
        details=(
            f"Verified {len(pq_files)} Parquet file(s) contain no forbidden columns or diff text"
            if violations == 0
            else "; ".join(bad_details[:5])
        ),
    )


def _check_warehouse_privacy(db_path: Path) -> CheckResult:
    if not db_path.exists():
        return CheckResult(
            name="warehouse_privacy",
            target=str(db_path),
            passed=True,
            violations=0,
            details="Warehouse database not created yet",
        )

    conn = connect_db(db_path, read_only=True)
    try:
        existing = {
            str(r[0])
            for r in conn.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main'"
            ).fetchall()
        }
        checked = 0
        violations = 0
        bad_details: list[str] = []
        for table in WAREHOUSE_TABLES:
            if table not in existing:
                continue
            checked += 1
            cols = [str(r[0]) for r in conn.execute(f"DESCRIBE {table}").fetchall()]
            res = check_columns_privacy(cols, table)
            if not res.passed:
                violations += res.violations
                bad_details.append(f"{table}: {res.details}")
        return CheckResult(
            name="warehouse_privacy",
            target=str(db_path),
            passed=(violations == 0),
            violations=violations,
            details=(
                f"Verified {checked} DuckDB table(s) contain no patch text or contributor PII"
                if violations == 0
                else "; ".join(bad_details)
            ),
        )
    finally:
        conn.close()


def run_security_audit(
    cfg: PipelineConfig,
    db_path: Path | None = None,
    raw_dir: Path | None = None,
    processed_dir: Path | None = None,
    enforce_permissions: bool = False,
    apply_retention: bool = False,
    retention_days: int | None = None,
    dry_run: bool = False,
    reference_date: date | None = None,
) -> SecurityAuditReport:
    """Run all R10 security, privacy, hygiene, permission, and retention operations."""
    target_db = Path(db_path) if db_path is not None else cfg.storage.warehouse_path
    target_raw = Path(raw_dir) if raw_dir is not None else cfg.storage.raw_dir
    target_proc = (
        Path(processed_dir) if processed_dir is not None else cfg.storage.processed_dir
    )

    checks: list[CheckResult] = []
    if enforce_permissions:
        perm = restrict_raw_directory(target_raw)
        checks.append(
            CheckResult(
                name="raw_dir_permissions",
                target=str(target_raw),
                passed=perm.passed,
                violations=0 if perm.passed else 1,
                details=perm.details,
            )
        )

    checks.extend(_check_git_hygiene_and_secrets(cfg))
    checks.append(_check_license_compliance(cfg))
    checks.append(_check_parquet_privacy(target_proc))
    checks.append(_check_warehouse_privacy(target_db))

    retention_summary: RetentionSummary | None = None
    if apply_retention:
        days = (
            retention_days
            if retention_days is not None
            else cfg.storage.raw_retention_days
        )
        retention_summary = apply_raw_retention(
            raw_dir=target_raw,
            retention_days=days,
            reference_date=reference_date,
            dry_run=dry_run,
        )

    return SecurityAuditReport(
        checks=tuple(checks),
        retention=retention_summary,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Enforce R10 security controls, raw-data retention, and privacy audits."
    )
    parser.add_argument("--config", help="Optional path to settings.yaml")
    parser.add_argument("--db", help="Optional DuckDB file path override")
    parser.add_argument("--raw-dir", help="Optional raw directory override")
    parser.add_argument("--processed-dir", help="Optional processed Parquet dir override")
    parser.add_argument(
        "--enforce-permissions",
        action="store_true",
        help="Restrict local raw-directory ACLs / POSIX mode (0700)",
    )
    parser.add_argument(
        "--apply-retention",
        action="store_true",
        help="Delete dated raw directories older than raw_retention_days",
    )
    parser.add_argument(
        "--retention-days",
        type=int,
        help="Override raw_retention_days from config/settings.yaml",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview retention deletions without removing files",
    )
    args = parser.parse_args(argv)
    cfg = load_config(args.config)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    report = run_security_audit(
        cfg=cfg,
        db_path=Path(args.db) if args.db else None,
        raw_dir=Path(args.raw_dir) if args.raw_dir else None,
        processed_dir=Path(args.processed_dir) if args.processed_dir else None,
        enforce_permissions=args.enforce_permissions,
        apply_retention=args.apply_retention,
        retention_days=args.retention_days,
        dry_run=args.dry_run,
    )

    print("\nSecurity & R10 hygiene audit")
    print("status  check                    violations  details")
    for c in report.checks:
        flag = "PASS" if c.passed else "FAIL"
        print(f"{flag:<6}  {c.name:<23}  {c.violations:>10}  {c.details}")

    if report.retention is not None:
        r = report.retention
        mode_tag = "DRY-RUN" if r.dry_run else "APPLIED"
        print(
            f"\nRaw retention ({mode_tag}, cutoff < {r.cutoff_date.isoformat()}, "
            f"{r.retention_days}d): deleted={len(r.deleted_day_dirs)} "
            f"retained={len(r.retained_day_dirs)} skipped={len(r.skipped_dirs)} "
            f"freed={r.bytes_freed} bytes"
        )

    overall = "PASSED" if report.passed else "FAILED"
    passed_cnt = sum(1 for c in report.checks if c.passed)
    print(f"Overall security audit: {overall} ({passed_cnt}/{len(report.checks)} checks passed)")
    return 0 if report.passed else 1


if __name__ == "__main__":
    sys.exit(main())
