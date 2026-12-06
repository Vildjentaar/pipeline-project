"""Step 10 — Analytical serving runner and EXPLAIN inspection (R9).

Executes the three stakeholder analytical SQL queries (plus an optional
extension-level drill-down) in read-only mode against the DuckDB star schema
and generates EXPLAIN execution plans for query performance inspection.

No dashboards, credential scanners, risk scores, or ML models are included
(intentionally out of scope).

Usage (from ``project/``)::

    python -m src.serve
    python -m src.serve --include-extension-detail
    python -m src.serve --explain patch_coverage
    python -m src.serve --no-explain
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from src.config import PipelineConfig, load_config
from src.load import connect_db
from src.transform import MART_TABLES
from src.validate import check_columns_privacy

logger = logging.getLogger(__name__)


class ServeError(Exception):
    """Raised when marts are missing, unsafe, or a serving query fails."""


@dataclass(frozen=True)
class QueryOutput:
    name: str
    sql_file: Path
    columns: tuple[str, ...]
    rows: tuple[tuple[Any, ...], ...]


@dataclass(frozen=True)
class ServeReport:
    db_path: Path
    queries: tuple[QueryOutput, ...]
    explain_target: str | None
    explain_plan: str | None
    filtered_explain_plan: str | None


PRIMARY_QUERIES: tuple[tuple[str, Path], ...] = (
    ("daily_change_volume", Path("sql/queries/01_daily_change_volume.sql")),
    ("workload_distribution", Path("sql/queries/02_workload_distribution.sql")),
    ("patch_coverage", Path("sql/queries/03_patch_coverage.sql")),
)

EXTENSION_DETAIL_QUERY: tuple[str, Path] = (
    "workload_by_extension",
    Path("sql/queries/02b_workload_by_extension.sql"),
)

# Used to demonstrate predicate pushdown on fact + dimension scans alongside
# the primary unfiltered workload aggregation.
FILTERED_EXPLAIN_SQL = """
SELECT
    r.repository_name,
    ft.file_category,
    ft.extension,
    COUNT(*) AS inspectable_file_records,
    SUM(f.changes) AS total_line_changes
FROM fact_file_change f
INNER JOIN dim_repository r ON f.repository_id = r.repository_id
INNER JOIN dim_file_type ft ON f.file_type_id = ft.file_type_id
WHERE f.patch_available = TRUE
  AND ft.file_category != 'test_snapshot'
GROUP BY r.repository_name, ft.file_category, ft.extension
ORDER BY inspectable_file_records DESC
"""


def _verify_marts_ready(conn: duckdb.DuckDBPyConnection) -> None:
    existing = {
        str(row[0])
        for row in conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'main'"
        ).fetchall()
    }
    missing = [t for t in MART_TABLES if t not in existing]
    if missing:
        raise ServeError(
            f"Missing analytical mart table(s): {', '.join(missing)}. "
            "Run 'python -m src.transform' first."
        )

    for table in MART_TABLES:
        cols = [str(r[0]) for r in conn.execute(f"DESCRIBE {table}").fetchall()]
        privacy = check_columns_privacy(cols, table)
        if not privacy.passed:
            raise ServeError(
                f"Mart schema privacy check failed on {table}: {privacy.details}"
            )


def _execute_query(
    conn: duckdb.DuckDBPyConnection,
    name: str,
    sql_path: Path,
) -> tuple[QueryOutput, str]:
    if not sql_path.exists():
        raise ServeError(f"Query SQL file not found: {sql_path}")
    sql = sql_path.read_text(encoding="utf-8")
    cursor = conn.execute(sql)
    columns = tuple(str(col[0]) for col in (cursor.description or []))
    rows = tuple(tuple(r) for r in cursor.fetchall())
    return QueryOutput(name=name, sql_file=sql_path, columns=columns, rows=rows), sql


def _explain_sql(conn: duckdb.DuckDBPyConnection, sql: str) -> str:
    rows = conn.execute(f"EXPLAIN {sql}").fetchall()
    return "\n".join(str(r[1]) for r in rows)


def run_serving_queries(
    cfg: PipelineConfig,
    db_path: Path | None = None,
    include_extension_detail: bool = False,
    explain_query: str | None = "workload_distribution",
) -> ServeReport:
    """Run analytical serving queries (read-only) and optional EXPLAIN plans."""
    target_db = Path(db_path) if db_path is not None else cfg.storage.warehouse_path
    if not target_db.exists():
        raise ServeError(f"DuckDB database does not exist: {target_db}")

    conn = connect_db(target_db, read_only=True)
    try:
        _verify_marts_ready(conn)

        specs = list(PRIMARY_QUERIES)
        if include_extension_detail:
            specs.append(EXTENSION_DETAIL_QUERY)

        outputs: list[QueryOutput] = []
        sql_by_name: dict[str, str] = {}
        for name, rel_path in specs:
            out, sql = _execute_query(conn, name, cfg.project_root / rel_path)
            outputs.append(out)
            sql_by_name[name] = sql

        explain_plan: str | None = None
        filtered_explain_plan: str | None = None
        if explain_query is not None:
            if explain_query not in sql_by_name:
                # Allow explaining extension detail even if omitted from printed tables
                if explain_query == EXTENSION_DETAIL_QUERY[0]:
                    ext_path = cfg.project_root / EXTENSION_DETAIL_QUERY[1]
                    if not ext_path.exists():
                        raise ServeError(f"Query SQL file not found: {ext_path}")
                    sql_by_name[explain_query] = ext_path.read_text(encoding="utf-8")
                else:
                    raise ServeError(
                        f"Unknown explain query {explain_query!r}; "
                        f"choose from {', '.join(sorted(sql_by_name))}"
                    )
            explain_plan = _explain_sql(conn, sql_by_name[explain_query])
            filtered_explain_plan = _explain_sql(conn, FILTERED_EXPLAIN_SQL)

        return ServeReport(
            db_path=target_db,
            queries=tuple(outputs),
            explain_target=explain_query,
            explain_plan=explain_plan,
            filtered_explain_plan=filtered_explain_plan,
        )
    finally:
        conn.close()


def format_table(columns: tuple[str, ...], rows: tuple[tuple[Any, ...], ...]) -> str:
    """Format query results as an aligned plain-ASCII table."""
    str_rows = [[str(v) for v in row] for row in rows]
    widths = [len(c) for c in columns]
    for r in str_rows:
        for i, val in enumerate(r):
            widths[i] = max(widths[i], len(val))

    def _is_num(val: Any) -> bool:
        return isinstance(val, (int, float)) and not isinstance(val, bool)

    right_align = [
        all(_is_num(r[i]) for r in rows) if rows else False
        for i in range(len(columns))
    ]

    def _fmt_cell(val: str, width: int, right: bool) -> str:
        return val.rjust(width) if right else val.ljust(width)

    header = "  ".join(_fmt_cell(c, widths[i], right_align[i]) for i, c in enumerate(columns))
    sep = "  ".join("-" * widths[i] for i in range(len(columns)))
    lines = [header, sep]
    for r in str_rows:
        lines.append(
            "  ".join(_fmt_cell(r[i], widths[i], right_align[i]) for i in range(len(columns)))
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    parser = argparse.ArgumentParser(
        description="Execute analytical serving queries and EXPLAIN against DuckDB marts."
    )
    parser.add_argument("--config", help="Optional path to settings.yaml")
    parser.add_argument("--db", help="Optional DuckDB file path override")
    parser.add_argument(
        "--include-extension-detail",
        action="store_true",
        help="Also execute companion extension-level breakdown query (02b)",
    )
    explain_group = parser.add_mutually_exclusive_group()
    explain_group.add_argument(
        "--explain",
        default="workload_distribution",
        help="Query name to run EXPLAIN on (default: workload_distribution)",
    )
    explain_group.add_argument(
        "--no-explain",
        action="store_true",
        help="Skip running EXPLAIN",
    )
    args = parser.parse_args(argv)
    cfg = load_config(args.config)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        report = run_serving_queries(
            cfg=cfg,
            db_path=Path(args.db) if args.db else None,
            include_extension_detail=args.include_extension_detail,
            explain_query=None if args.no_explain else args.explain,
        )
    except (ServeError, FileNotFoundError, duckdb.Error) as exc:
        logger.error("Serving failed: %s", exc)
        return 1

    print(f"\nAnalytical serving results from {report.db_path}")
    print(
        "Note: file_category is an extension-only heuristic; percentages measure "
        "changed-file records, not unique files, commits, or exposure."
    )
    for q in report.queries:
        print(f"\n=== {q.name} ({q.sql_file.name}, {len(q.rows)} rows) ===")
        print(format_table(q.columns, q.rows))

    if report.explain_plan is not None:
        print(f"\n=== EXPLAIN ({report.explain_target}) ===")
        print(report.explain_plan)
    if report.filtered_explain_plan is not None:
        print("\n=== EXPLAIN (filtered_non_snapshot_inspectable_workload) ===")
        print(report.filtered_explain_plan)

    return 0


if __name__ == "__main__":
    sys.exit(main())
