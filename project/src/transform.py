"""Step 9 — SQL transformations and star schema mart builder (R8).

Transforms the cleaned monthly-partitioned Parquet datasets under
``data/processed/`` into an analytical star schema inside DuckDB:

- ``dim_repository`` (repository_id PK, repository_name, primary_language)
- ``dim_date`` (date_id PK, full_date, year, month, day)
- ``dim_file_type`` (file_type_id PK, extension)
- ``fact_file_change`` (repository_id FK, date_id FK, file_type_id FK,
  commit_sha, filename, change_status, additions, deletions, changes,
  patch_available)

Safety guarantees:
- Pre-transform Parquet gate: invokes ``src.export.validate_parquet_exports``
  before modifying any mart tables, preventing builds from incomplete,
  inconsistent, or privacy-violating Parquet datasets.
- Transactional rebuild: executes ``sql/marts/build_star_schema.sql`` and
  ``sql/marts/validate_marts.sql`` (plus schema privacy checks on all four
  marts) inside a single DuckDB transaction so rebuilds are atomic and
  idempotent.

Usage (from ``project/``)::

    python -m src.transform
    python -m src.transform --db path/to/db.duckdb --processed-dir path/to/processed
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from pathlib import Path

import duckdb

from src.config import PipelineConfig, load_config
from src.export import _sql_quote_path, validate_parquet_exports
from src.load import connect_db
from src.validate import CheckResult, check_columns_privacy

logger = logging.getLogger(__name__)

BUILD_MARTS_SQL_PATH = Path("sql/marts/build_star_schema.sql")
VALIDATE_MARTS_SQL_PATH = Path("sql/marts/validate_marts.sql")
MART_TABLES = ("dim_repository", "dim_date", "dim_file_type", "fact_file_change")


class TransformError(Exception):
    """Raised when pre-transform Parquet validation or mart building fails."""


@dataclass(frozen=True)
class TransformSummary:
    db_path: Path
    processed_dir: Path
    table_counts: dict[str, int]
    pre_checks: tuple[CheckResult, ...]
    post_checks: tuple[CheckResult, ...]

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.pre_checks) and all(
            c.passed for c in self.post_checks
        )


def _staging_months_if_present(conn: duckdb.DuckDBPyConnection) -> list[str]:
    tables = {
        row[0]
        for row in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
        ).fetchall()
    }
    if "stg_commits" not in tables:
        return []
    return [
        str(r[0])
        for r in conn.execute(
            "SELECT DISTINCT commit_month FROM stg_commits ORDER BY commit_month"
        ).fetchall()
    ]


def build_star_schema(
    cfg: PipelineConfig,
    db_path: Path | None = None,
    processed_dir: Path | None = None,
) -> TransformSummary:
    """Validate cleaned Parquet datasets, then atomically rebuild star schema marts."""
    target_db = Path(db_path) if db_path is not None else cfg.storage.warehouse_path
    target_processed = (
        Path(processed_dir) if processed_dir is not None else cfg.storage.processed_dir
    )
    target_db.parent.mkdir(parents=True, exist_ok=True)

    conn = connect_db(target_db)
    try:
        # 1. Pre-transform Parquet gate: refuse to build marts from incomplete/invalid Parquet
        expected_months = _staging_months_if_present(conn)
        pre_checks = validate_parquet_exports(
            output_dir=target_processed,
            conn=conn,
            exported_months=expected_months,
        )
        failed_pre = [c for c in pre_checks if not c.passed]
        if failed_pre:
            detail = ", ".join(
                f"{c.name}({c.target}:{c.violations})" for c in failed_pre
            )
            raise TransformError(
                f"Pre-transform Parquet validation FAILED — aborting mart rebuild: {detail}"
            )

        commits_glob = _sql_quote_path(target_processed / "commits") + "/**/*.parquet"
        fc_glob = _sql_quote_path(target_processed / "file_changes") + "/**/*.parquet"

        build_sql = (cfg.project_root / BUILD_MARTS_SQL_PATH).read_text(encoding="utf-8")
        validate_sql = (cfg.project_root / VALIDATE_MARTS_SQL_PATH).read_text(
            encoding="utf-8"
        )

        # 2. Create temporary views pointing at validated cleaned Parquet datasets
        conn.execute(
            f"CREATE OR REPLACE TEMP VIEW cleaned_commits AS "
            f"SELECT * FROM read_parquet('{commits_glob}', hive_partitioning=true)"
        )
        conn.execute(
            f"CREATE OR REPLACE TEMP VIEW cleaned_file_changes AS "
            f"SELECT * FROM read_parquet('{fc_glob}', hive_partitioning=true)"
        )

        # 3. Atomic transactional rebuild + post-build integrity & privacy checks
        conn.begin()
        try:
            conn.execute(build_sql)

            post_checks: list[CheckResult] = [
                CheckResult(
                    name=str(name),
                    target=str(target),
                    passed=(int(violations) == 0),
                    violations=int(violations),
                    details=str(details),
                )
                for name, target, violations, details in conn.execute(
                    validate_sql
                ).fetchall()
            ]
            for table in MART_TABLES:
                cols = [
                    str(r[0]) for r in conn.execute(f"DESCRIBE {table}").fetchall()
                ]
                post_checks.append(check_columns_privacy(cols, table))

            failed_post = [c for c in post_checks if not c.passed]
            if failed_post:
                detail = ", ".join(
                    f"{c.name}({c.target}:{c.violations})" for c in failed_post
                )
                raise TransformError(
                    f"Post-build mart validation FAILED — rolling back: {detail}"
                )

            conn.commit()
        except BaseException:
            conn.rollback()
            raise

        table_counts = {
            table: int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
            for table in MART_TABLES
        }
        return TransformSummary(
            db_path=target_db,
            processed_dir=target_processed,
            table_counts=table_counts,
            pre_checks=tuple(pre_checks),
            post_checks=tuple(post_checks),
        )
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build analytical star schema marts in DuckDB from cleaned Parquet datasets."
    )
    parser.add_argument("--config", help="Optional path to settings.yaml")
    parser.add_argument("--db", help="Optional DuckDB file path override")
    parser.add_argument(
        "--processed-dir",
        help="Optional cleaned Parquet root directory override (default: data/processed)",
    )
    args = parser.parse_args(argv)
    cfg = load_config(args.config)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        summary = build_star_schema(
            cfg=cfg,
            db_path=Path(args.db) if args.db else None,
            processed_dir=Path(args.processed_dir) if args.processed_dir else None,
        )
    except (TransformError, FileNotFoundError, ValueError, duckdb.Error) as exc:
        logger.error("Transform failed: %s", exc)
        return 1

    print(f"\nBuilt star schema in {summary.db_path} from {summary.processed_dir}")
    print("table              rows")
    for table, count in summary.table_counts.items():
        print(f"{table:<18} {count:>6}")
    print(
        f"Pre-transform Parquet checks: PASSED ({len(summary.pre_checks)}/{len(summary.pre_checks)})"
    )
    print(
        f"Post-build mart checks:       PASSED ({len(summary.post_checks)}/{len(summary.post_checks)})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
