import dataclasses

import pytest

from src.export import export_parquet
from src.load import load_run
from src.serve import ServeError, main as serve_main, run_serving_queries
from src.transform import build_star_schema
from tests.helpers import pause_free_cfg


@pytest.fixture
def mart_env(tmp_path):
    """Build complete star schema marts from the committed sanitized fixture."""
    c = pause_free_cfg()
    cfg = dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            processed_dir=tmp_path / "processed",
            warehouse_path=tmp_path / "warehouse" / "test.duckdb",
        ),
    )
    fixture_dir = cfg.project_root / "tests" / "fixtures" / "sample_run"
    load_run(fixture_dir, cfg)
    export_parquet(cfg, run_dir=fixture_dir)
    build_star_schema(cfg)
    return cfg


def test_serving_queries_answer_all_three_stakeholder_questions(mart_env):
    cfg = mart_env
    report = run_serving_queries(cfg, include_extension_detail=True)

    assert tuple(q.name for q in report.queries) == (
        "daily_change_volume",
        "workload_distribution",
        "patch_coverage",
        "workload_by_extension",
    )

    q_by_name = {q.name: q for q in report.queries}

    # 1. Daily change volume: 3 dates in sample_run, 5 total changed-file records (3 with patch, 2 missing)
    q1 = q_by_name["daily_change_volume"]
    assert len(q1.rows) == 3
    assert sum(r[1] for r in q1.rows) == 5
    assert sum(r[2] for r in q1.rows) == 3
    assert sum(r[3] for r in q1.rows) == 2

    # 2. Workload distribution by repository & file_category
    q2 = q_by_name["workload_distribution"]
    assert sum(r[3] for r in q2.rows) == 5
    assert round(sum(r[7] for r in q2.rows), 1) == 100.0

    # 3. Patch coverage: grand total row first -> 5 total, 3 with patch, 2 missing (40.0%)
    q3 = q_by_name["patch_coverage"]
    assert q3.rows[0] == ("ALL_REPOSITORIES", "ALL_CATEGORIES", 5, 3, 2, 40.0)

    # 4. Companion extension-level detail
    q2b = q_by_name["workload_by_extension"]
    assert len(q2b.rows) == 5
    assert sum(r[3] for r in q2b.rows) == 5


def test_explain_plan_captures_scans_joins_filters_and_aggregation(mart_env):
    cfg = mart_env
    report = run_serving_queries(cfg, explain_query="workload_distribution")

    assert report.explain_target == "workload_distribution"
    assert report.explain_plan is not None
    for op in ("Seq Scan", "Hash Join", "Hash Group By", "Order By"):
        assert op in report.explain_plan

    assert report.filtered_explain_plan is not None
    assert "Filters:" in report.filtered_explain_plan
    assert "patch_available" in report.filtered_explain_plan
    assert "file_category" in report.filtered_explain_plan


def test_serve_fails_when_marts_missing(tmp_path):
    c = pause_free_cfg()
    cfg = dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            warehouse_path=tmp_path / "warehouse" / "staging_only.duckdb",
        ),
    )
    fixture_dir = cfg.project_root / "tests" / "fixtures" / "sample_run"
    load_run(fixture_dir, cfg)  # staging only; no star schema marts

    with pytest.raises(ServeError, match="Missing analytical mart table"):
        run_serving_queries(cfg)

    rc = serve_main(["--db", str(cfg.storage.warehouse_path)])
    assert rc == 1


def test_serve_cli_runs_cleanly(mart_env):
    cfg = mart_env
    rc = serve_main(
        ["--db", str(cfg.storage.warehouse_path), "--include-extension-detail"]
    )
    assert rc == 0
