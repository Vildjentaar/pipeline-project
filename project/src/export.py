"""Step 8 — Cleaned data and monthly-partitioned Parquet export (R7, R10).

Exports validated DuckDB staging tables (``stg_commits``, ``stg_file_changes``)
into Hive-partitioned Parquet datasets under ``data/processed/``:

    data/processed/
    ├── commits/
    │   └── commit_month=YYYY-MM/data.parquet
    └── file_changes/
        └── commit_month=YYYY-MM/data.parquet

Guarantees:
- Pre-export quality gate: runs ``src.validate.validate_database`` first and
  aborts without writing any files if validation fails.
- Explicit column allow-list: retains only cleaned metadata and the boolean
  ``patch_available`` flag; never exports patch text, commit messages, or
  contributor identities.
- Atomic per-partition replacement: writes each affected ``commit_month``
  partition to a temporary sibling file, verifies the Parquet file directly,
  and atomically swaps it into place via ``os.replace`` (idempotent &
  backfill-safe). Note: atomicity applies per partition file, not as a single
  multi-partition transaction across datasets/months; a mid-export failure can
  temporarily leave mixed partition versions until ``src.export`` is re-run.
- Post-export Parquet validation: verifies schema privacy, key uniqueness,
  partition purity, cross-dataset referential integrity, and staging row-count
  reconciliation directly on the exported Parquet files.

Usage (from ``project/``)::

    python -m src.export
    python -m src.export --run-dir data/raw/2026-12-05/run_001
    python -m src.export --months 2026-11
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import duckdb

from src.config import PipelineConfig, load_config
from src.load import connect_db, find_latest_loadable_run
from src.validate import (
    CheckResult,
    ValidationError,
    check_columns_privacy,
    validate_database,
)

logger = logging.getLogger(__name__)

MONTH_PATTERN = re.compile(r"^[0-9]{4}-(0[1-9]|1[0-2])$")
PARQUET_FILENAME = "data.parquet"

# Explicit cleaned column allow-lists (R7, R10). Never use SELECT *.
CLEAN_COMMITS_COLUMNS: tuple[str, ...] = (
    "repository",
    "commit_sha",
    "default_branch",
    "primary_language",
    "commit_timestamp",
    "commit_date",
    "commit_month",
    "parent_count",
    "files_changed",
    "total_additions",
    "total_deletions",
    "total_changes",
)

CLEAN_FILE_CHANGES_COLUMNS: tuple[str, ...] = (
    "repository",
    "commit_sha",
    "commit_date",
    "commit_month",
    "filename",
    "file_extension",
    "status",
    "additions",
    "deletions",
    "changes",
    "patch_available",
)


class ExportError(Exception):
    """Raised when pre-export validation, Parquet export, or post-export checks fail."""


@dataclass(frozen=True)
class PartitionExportResult:
    dataset: str
    commit_month: str
    path: Path
    row_count: int
    bytes: int


@dataclass(frozen=True)
class ExportSummary:
    db_path: Path
    output_dir: Path
    months_exported: tuple[str, ...]
    partitions: tuple[PartitionExportResult, ...]
    checks: tuple[CheckResult, ...]

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)


def _sql_quote_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def _validate_month_format(month: str) -> str:
    if not MONTH_PATTERN.match(month):
        raise ExportError(f"Invalid commit_month format (expected YYYY-MM): {month!r}")
    return month


def _select_target_months(
    conn: duckdb.DuckDBPyConnection,
    months: Iterable[str] | None,
) -> list[str]:
    db_months = [
        str(row[0])
        for row in conn.execute(
            "SELECT DISTINCT commit_month FROM stg_commits ORDER BY commit_month"
        ).fetchall()
    ]
    if months is None:
        return db_months

    requested = sorted({_validate_month_format(m) for m in months})
    missing = [m for m in requested if m not in db_months]
    if missing:
        raise ExportError(
            f"Requested commit_month(s) not present in stg_commits: {', '.join(missing)}"
        )
    return requested


def _export_single_partition(
    conn: duckdb.DuckDBPyConnection,
    dataset: str,
    source_table: str,
    columns: tuple[str, ...],
    order_by: str,
    month: str,
    output_dir: Path,
) -> PartitionExportResult:
    """Write one commit_month partition atomically and verify its Parquet schema."""
    _validate_month_format(month)
    partition_dir = output_dir / dataset / f"commit_month={month}"
    partition_dir.mkdir(parents=True, exist_ok=True)
    final_path = partition_dir / PARQUET_FILENAME
    tmp_path = partition_dir / f".{PARQUET_FILENAME}.tmp"

    col_list = ", ".join(columns)
    safe_month = month.replace("'", "''")
    sql = (
        f"COPY ("
        f"SELECT {col_list} FROM {source_table} "
        f"WHERE commit_month = '{safe_month}' "
        f"ORDER BY {order_by}"
        f") TO '{_sql_quote_path(tmp_path)}' "
        f"(FORMAT PARQUET, COMPRESSION ZSTD)"
    )

    try:
        conn.execute(sql)

        # Inspect the ACTUAL staged Parquet file before atomic promotion
        pq_ref = f"read_parquet('{_sql_quote_path(tmp_path)}')"
        actual_cols = [
            str(row[0]) for row in conn.execute(f"DESCRIBE SELECT * FROM {pq_ref}").fetchall()
        ]
        privacy = check_columns_privacy(actual_cols, f"parquet:{dataset}:{month}")
        if not privacy.passed:
            raise ExportError(f"Parquet privacy check failed: {privacy.details}")
        if tuple(actual_cols) != columns:
            raise ExportError(
                f"Parquet schema mismatch for {dataset}/{month}: "
                f"expected {list(columns)}, got {actual_cols}"
            )

        pq_count = int(conn.execute(f"SELECT COUNT(*) FROM {pq_ref}").fetchone()[0])
        db_count = int(
            conn.execute(
                f"SELECT COUNT(*) FROM {source_table} WHERE commit_month = ?", [month]
            ).fetchone()[0]
        )
        if pq_count != db_count:
            raise ExportError(
                f"Row count mismatch for {dataset}/{month}: staging={db_count}, parquet={pq_count}"
            )

        # Remove any stale extra *.parquet files in this partition so reprocessing replaces cleanly
        for stale in partition_dir.glob("*.parquet"):
            if stale.name != PARQUET_FILENAME:
                stale.unlink()

        os.replace(tmp_path, final_path)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    return PartitionExportResult(
        dataset=dataset,
        commit_month=month,
        path=final_path,
        row_count=pq_count,
        bytes=final_path.stat().st_size,
    )


def validate_parquet_exports(
    output_dir: Path,
    conn: duckdb.DuckDBPyConnection,
    exported_months: Iterable[str],
) -> list[CheckResult]:
    """Validate the actual exported Parquet files on disk (privacy, keys, partitions, RI)."""
    checks: list[CheckResult] = []
    months_list = sorted(exported_months)

    commits_files = sorted((output_dir / "commits").glob("commit_month=*/data.parquet"))
    fc_files = sorted((output_dir / "file_changes").glob("commit_month=*/data.parquet"))

    if not commits_files or not fc_files:
        checks.append(
            CheckResult(
                name="parquet_presence",
                target=str(output_dir),
                passed=False,
                violations=1,
                details="Expected Parquet partitions in both commits/ and file_changes/",
            )
        )
        return checks

    commit_folder_months = sorted(
        f.parent.name.split("commit_month=", 1)[-1] for f in commits_files
    )
    fc_folder_months = sorted(
        f.parent.name.split("commit_month=", 1)[-1] for f in fc_files
    )
    expected_set = set(months_list) if months_list else set(commit_folder_months)
    missing_or_extra = (
        (set(commit_folder_months) ^ set(fc_folder_months))
        | (expected_set - set(commit_folder_months))
        | (expected_set - set(fc_folder_months))
    )
    checks.append(
        CheckResult(
            name="partition_completeness",
            target=str(output_dir),
            passed=(len(missing_or_extra) == 0),
            violations=len(missing_or_extra),
            details=(
                f"Matching partitions across commits and file_changes: {commit_folder_months}"
                if not missing_or_extra
                else f"Partition mismatch/missing months: {sorted(missing_or_extra)}"
            ),
        )
    )

    # 1. Per-file schema privacy + partition purity on EVERY Parquet file
    for dataset, files, expected_cols in (
        ("commits", commits_files, CLEAN_COMMITS_COLUMNS),
        ("file_changes", fc_files, CLEAN_FILE_CHANGES_COLUMNS),
    ):
        for pq_file in files:
            folder_month = pq_file.parent.name.split("commit_month=", 1)[-1]
            pq_ref = f"read_parquet('{_sql_quote_path(pq_file)}')"
            actual_cols = [
                str(r[0]) for r in conn.execute(f"DESCRIBE SELECT * FROM {pq_ref}").fetchall()
            ]
            checks.append(
                check_columns_privacy(actual_cols, f"parquet:{dataset}:{folder_month}")
            )

            schema_ok = tuple(actual_cols) == expected_cols
            checks.append(
                CheckResult(
                    name="parquet_schema",
                    target=f"parquet:{dataset}:{folder_month}",
                    passed=schema_ok,
                    violations=0 if schema_ok else 1,
                    details=(
                        "Exact cleaned column allow-list verified"
                        if schema_ok
                        else f"Unexpected schema: {actual_cols}"
                    ),
                )
            )

            misrouted = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM {pq_ref} "
                    f"WHERE commit_month != ? OR strftime(commit_date, '%Y-%m') != ?",
                    [folder_month, folder_month],
                ).fetchone()[0]
            )
            checks.append(
                CheckResult(
                    name="partition_purity",
                    target=f"parquet:{dataset}:{folder_month}",
                    passed=(misrouted == 0),
                    violations=misrouted,
                    details=(
                        f"All rows match partition commit_month={folder_month}"
                        if misrouted == 0
                        else f"{misrouted} rows do not match partition {folder_month}"
                    ),
                )
            )

    commits_glob = _sql_quote_path(output_dir / "commits") + "/**/*.parquet"
    fc_glob = _sql_quote_path(output_dir / "file_changes") + "/**/*.parquet"
    commits_pq = f"read_parquet('{commits_glob}', hive_partitioning=true)"
    fc_pq = f"read_parquet('{fc_glob}', hive_partitioning=true)"

    # 2. Uniqueness across the full Hive-partitioned Parquet datasets
    dup_commits = int(
        conn.execute(
            f"SELECT COUNT(*) FROM ("
            f"  SELECT repository, commit_sha FROM {commits_pq} "
            f"  GROUP BY repository, commit_sha HAVING COUNT(*) > 1"
            f")"
        ).fetchone()[0]
    )
    checks.append(
        CheckResult(
            name="parquet_uniqueness",
            target="parquet:commits",
            passed=(dup_commits == 0),
            violations=dup_commits,
            details="No duplicate (repository, commit_sha) keys in commits Parquet",
        )
    )

    dup_files = int(
        conn.execute(
            f"SELECT COUNT(*) FROM ("
            f"  SELECT repository, commit_sha, filename FROM {fc_pq} "
            f"  GROUP BY repository, commit_sha, filename HAVING COUNT(*) > 1"
            f")"
        ).fetchone()[0]
    )
    checks.append(
        CheckResult(
            name="parquet_uniqueness",
            target="parquet:file_changes",
            passed=(dup_files == 0),
            violations=dup_files,
            details="No duplicate (repository, commit_sha, filename) keys in file_changes Parquet",
        )
    )

    # 3. Cross-dataset referential integrity on the exported Parquet files
    orphan_files = int(
        conn.execute(
            f"SELECT COUNT(*) FROM {fc_pq} f "
            f"LEFT JOIN {commits_pq} c "
            f"  ON f.repository = c.repository AND f.commit_sha = c.commit_sha "
            f"WHERE c.commit_sha IS NULL"
        ).fetchone()[0]
    )
    checks.append(
        CheckResult(
            name="parquet_referential_integrity",
            target="parquet:file_changes->commits",
            passed=(orphan_files == 0),
            violations=orphan_files,
            details="Every file_change Parquet row references a valid commit in commits Parquet",
        )
    )

    count_mismatch = int(
        conn.execute(
            f"SELECT COUNT(*) FROM {commits_pq} c "
            f"LEFT JOIN ("
            f"  SELECT repository, commit_sha, COUNT(*)::INTEGER AS actual_files "
            f"  FROM {fc_pq} GROUP BY repository, commit_sha"
            f") f ON c.repository = f.repository AND c.commit_sha = f.commit_sha "
            f"WHERE c.files_changed != COALESCE(f.actual_files, 0)"
        ).fetchone()[0]
    )
    checks.append(
        CheckResult(
            name="parquet_referential_integrity",
            target="parquet:commits.files_changed",
            passed=(count_mismatch == 0),
            violations=count_mismatch,
            details="commits Parquet files_changed matches file_changes Parquet row counts",
        )
    )

    # 4. Reconciliation against DuckDB staging for every exported month
    if months_list:
        placeholders = ", ".join(["?"] * len(months_list))
        for dataset, table, pq_expr in (
            ("commits", "stg_commits", commits_pq),
            ("file_changes", "stg_file_changes", fc_pq),
        ):
            stg_cnt = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE commit_month IN ({placeholders})",
                    months_list,
                ).fetchone()[0]
            )
            pq_cnt = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM {pq_expr} WHERE commit_month IN ({placeholders})",
                    months_list,
                ).fetchone()[0]
            )
            diff = abs(stg_cnt - pq_cnt)
            checks.append(
                CheckResult(
                    name="parquet_reconciliation",
                    target=f"parquet:{dataset}",
                    passed=(diff == 0),
                    violations=diff,
                    details=(
                        f"Exported months {months_list}: staging={stg_cnt}, parquet={pq_cnt}"
                    ),
                )
            )

    return checks


def export_parquet(
    cfg: PipelineConfig,
    db_path: Path | None = None,
    output_dir: Path | None = None,
    run_dir: Path | None = None,
    months: Iterable[str] | None = None,
) -> ExportSummary:
    """Validate staging data, then atomically export monthly-partitioned Parquet datasets."""
    target_db = Path(db_path) if db_path is not None else cfg.storage.warehouse_path
    target_out = Path(output_dir) if output_dir is not None else cfg.storage.processed_dir

    # Mandatory pre-export quality gate: never publish invalid or unvalidated data
    try:
        val_report = validate_database(cfg=cfg, db_path=target_db, run_dir=run_dir)
    except ValidationError as exc:
        raise ExportError(f"Pre-export validation error: {exc}") from exc

    if not val_report.passed:
        failed_names = ", ".join(
            f"{c.name}({c.target}:{c.violations})" for c in val_report.failed_checks
        )
        raise ExportError(
            f"Pre-export quality gate FAILED — aborting Parquet publication: {failed_names}"
        )

    conn = connect_db(target_db, read_only=True)
    try:
        target_months = _select_target_months(conn, months)
        if not target_months:
            raise ExportError("No rows present in stg_commits to export")

        partitions: list[PartitionExportResult] = []
        for month in target_months:
            partitions.append(
                _export_single_partition(
                    conn=conn,
                    dataset="commits",
                    source_table="stg_commits",
                    columns=CLEAN_COMMITS_COLUMNS,
                    order_by="repository, commit_timestamp, commit_sha",
                    month=month,
                    output_dir=target_out,
                )
            )
            partitions.append(
                _export_single_partition(
                    conn=conn,
                    dataset="file_changes",
                    source_table="stg_file_changes",
                    columns=CLEAN_FILE_CHANGES_COLUMNS,
                    order_by="repository, commit_date, commit_sha, filename",
                    month=month,
                    output_dir=target_out,
                )
            )

        pq_checks = validate_parquet_exports(target_out, conn, target_months)
        summary = ExportSummary(
            db_path=target_db,
            output_dir=target_out,
            months_exported=tuple(target_months),
            partitions=tuple(partitions),
            checks=tuple(pq_checks),
        )
        if not summary.passed:
            failed = ", ".join(
                f"{c.name}({c.target}:{c.violations})"
                for c in pq_checks
                if not c.passed
            )
            raise ExportError(f"Post-export Parquet validation FAILED: {failed}")
        return summary
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Export validated DuckDB staging tables into monthly-partitioned Parquet."
    )
    parser.add_argument("--config", help="Optional path to settings.yaml")
    parser.add_argument("--db", help="Optional DuckDB file path override")
    parser.add_argument(
        "--output-dir",
        help="Optional processed Parquet root directory override (default: data/processed)",
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--run-dir",
        help="Raw run directory to include in pre-export manifest/patch reconciliation",
    )
    source.add_argument(
        "--latest",
        action="store_true",
        help="Include the latest loadable raw run in pre-export validation",
    )
    parser.add_argument(
        "--months",
        nargs="+",
        help="Optional list of YYYY-MM commit_month partitions to rebuild (default: all)",
    )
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

        summary = export_parquet(
            cfg=cfg,
            db_path=Path(args.db) if args.db else None,
            output_dir=Path(args.output_dir) if args.output_dir else None,
            run_dir=run_dir,
            months=args.months,
        )
    except (ExportError, FileNotFoundError, ValueError, duckdb.Error) as exc:
        logger.error("Export failed: %s", exc)
        return 1

    print(f"\nExported partitioned Parquet to {summary.output_dir}")
    print("dataset       commit_month    rows      bytes  path")
    for p in summary.partitions:
        rel = p.path.relative_to(summary.output_dir).as_posix()
        print(f"{p.dataset:<13} {p.commit_month:<12} {p.row_count:>7} {p.bytes:>10}  {rel}")
    passed_cnt = sum(1 for c in summary.checks if c.passed)
    print(
        f"Post-export Parquet checks: PASSED ({passed_cnt}/{len(summary.checks)} checks passed)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
