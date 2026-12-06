import dataclasses
import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dags import github_pipeline
from src.config import load_config
from src.extract import main as extract_main
from src.load import connect_db, get_watermarks
from src.raw_storage import write_atomic
from tests.helpers import client_for, make_response, pause_free_cfg


def _make_incremental_run(
    src_dir: Path, dst_dir: Path, additions: int, run_id: str
) -> Path:
    """Clone sample_run into dst_dir as a Dec 5-6 incremental run with a new commit."""
    shutil.copytree(src_dir, dst_dir)
    manifest_path = dst_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    new_sha = "9" * 40
    detail_rel = f"astral-sh/ruff/commit_details/{new_sha}_p001.json"
    detail_path = dst_dir / detail_rel
    orig_detail_rel = (
        "astral-sh/ruff/commit_details/"
        "3333333333333333333333333333333333333333_p001.json"
    )
    detail = json.loads((dst_dir / orig_detail_rel).read_text(encoding="utf-8"))
    detail["sha"] = new_sha
    detail["commit"]["committer"]["date"] = "2026-12-06T10:00:00Z"
    detail["commit"]["author"]["date"] = "2026-12-06T10:00:00Z"
    detail["files"] = [
        {
            "filename": "crates/ruff_linter/src/new_rule.rs",
            "status": "added",
            "additions": additions,
            "deletions": 0,
            "changes": max(0, additions),
            "patch": "@@ -0,0 +1 @@\n+// rule",
        }
    ]
    detail_bytes = json.dumps(detail, indent=2).encode("utf-8")
    detail_path.write_bytes(detail_bytes)

    list_rel = "astral-sh/ruff/commits/page_0001.json"
    list_path = dst_dir / list_rel
    list_bytes = json.dumps(
        [{"sha": "3" * 40}, {"sha": new_sha}], indent=2
    ).encode("utf-8")
    list_path.write_bytes(list_bytes)

    manifest["run_id"] = run_id
    manifest["window"] = {
        "since": "2026-12-05T00:00:00Z",
        "until": "2026-12-06T12:00:00Z",
    }
    for r in manifest["repositories"]:
        r["window"] = dict(manifest["window"])
        if r["repository"] == "astral-sh/ruff":
            r["commits_discovered"] = 2
            r["details_retrieved"] = 2
            r["detail_pages"] = 2
            r["stored"]["list_records"] = 2
            r["stored"]["detail_files"] = 2
            r["stored"]["detail_commits"] = 2
            r["stored"]["total_files"] = 4

    manifest["files"].append(
        {
            "path": detail_rel,
            "kind": "commit_detail",
            "repository": "astral-sh/ruff",
            "bytes": len(detail_bytes),
            "sha256": hashlib.sha256(detail_bytes).hexdigest(),
        }
    )
    for f in manifest["files"]:
        raw = (dst_dir / f["path"]).read_bytes()
        f["bytes"] = len(raw)
        f["sha256"] = hashlib.sha256(raw).hexdigest()
    manifest["totals"]["commits"] = 4
    manifest["totals"]["detail_pages"] = 5
    manifest["totals"]["stored_files"] = len(manifest["files"])
    manifest["totals"]["stored_bytes"] = sum(f["bytes"] for f in manifest["files"])
    write_atomic(manifest_path, json.dumps(manifest, indent=2).encode("utf-8"))
    return dst_dir


def test_dag_metadata_and_task_specs():
    assert github_pipeline.DAG_ID == "github_exposure_pipeline"
    assert github_pipeline.SCHEDULE == "0 2 * * *"
    assert github_pipeline.MAX_ACTIVE_RUNS == 1
    assert github_pipeline.CATCHUP is False

    assert github_pipeline.TASK_ORDER == (
        "extract_github_data",
        "load_raw_to_duckdb",
        "validate_staging_data",
        "export_partitioned_parquet",
        "build_star_schema",
        "execute_serving_queries",
        "commit_high_water_marks",
        "apply_raw_retention_policy",
    )
    # Retention follows watermark commit after serving succeeds; validate fails fast
    assert github_pipeline.TASK_ORDER[-2:] == (
        "commit_high_water_marks",
        "apply_raw_retention_policy",
    )
    assert github_pipeline.TASK_SPECS["extract_github_data"].retries == 1
    assert github_pipeline.TASK_SPECS["validate_staging_data"].retries == 0
    for task_id in github_pipeline.TASK_ORDER:
        spec = github_pipeline.TASK_SPECS[task_id]
        assert spec.execution_timeout.total_seconds() > 0


def test_extract_run_dir_out_flag(tmp_path, monkeypatch):
    import src.extract as extract_mod

    c = pause_free_cfg()
    cfg = dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            raw_dir=tmp_path / "raw",
            logs_dir=tmp_path / "logs",
            warehouse_path=tmp_path / "warehouse" / "none.duckdb",
        ),
    )
    fake_client, _, _ = client_for(
        cfg,
        [
            make_response(body={"default_branch": "master", "language": "Python"}),
            make_response(body=[]),
        ],
    )
    monkeypatch.setattr(extract_mod, "load_config", lambda _=None: cfg)
    monkeypatch.setattr(extract_mod, "get_github_token", lambda required=True: "tok")
    monkeypatch.setattr(extract_mod, "GitHubClient", lambda _cfg, _tok: fake_client)

    out_file = tmp_path / "run_dir.txt"
    rc = extract_main(
        [
            "--repo",
            "encode/httpx",
            "--raw-dir",
            str(tmp_path / "raw"),
            "--run-dir-out",
            str(out_file),
        ]
    )
    assert rc == 0
    assert out_file.exists()
    written_dir = Path(out_file.read_text(encoding="utf-8").strip())
    assert written_dir.exists()
    assert (written_dir / "manifest.json").exists()


def test_pipeline_stages_defer_watermark_until_final_step(tmp_path, monkeypatch):
    cfg = load_config()
    fixture_dir = cfg.project_root / "tests" / "fixtures" / "sample_run"
    db_path = tmp_path / "warehouse" / "dag_test.duckdb"
    processed_dir = tmp_path / "processed"
    conf = {
        "skip_extract_run_dir": str(fixture_dir),
        "db_path": str(db_path),
        "processed_dir": str(processed_dir),
    }

    # Spy on CLI args to ensure --latest is never passed
    recorded_cmds = []
    orig_run_module = github_pipeline._run_module

    def spy_run_module(module, args, python_bin=None):
        recorded_cmds.append((module, list(args)))
        return orig_run_module(module, args, python_bin=python_bin)

    monkeypatch.setattr(github_pipeline, "_run_module", spy_run_module)

    run_dir = github_pipeline.task_extract(pipeline_conf=conf)
    assert Path(run_dir).resolve() == fixture_dir.resolve()

    # Load -> Validate -> Export -> Transform -> Serve must all keep watermarks empty
    github_pipeline.task_load(run_dir=run_dir, pipeline_conf=conf)
    assert get_watermarks(db_path) == {}

    github_pipeline.task_validate(run_dir=run_dir, pipeline_conf=conf)
    assert get_watermarks(db_path) == {}

    github_pipeline.task_export(run_dir=run_dir, pipeline_conf=conf)
    assert get_watermarks(db_path) == {}

    github_pipeline.task_transform(pipeline_conf=conf)
    assert get_watermarks(db_path) == {}

    github_pipeline.task_serve(pipeline_conf=conf)
    assert get_watermarks(db_path) == {}

    # Final task advances watermarks to window_until
    github_pipeline.task_commit_state(run_dir=run_dir, pipeline_conf=conf)
    wms = get_watermarks(db_path)
    expected_until = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    assert wms["astral-sh/ruff"] == expected_until
    assert wms["fastapi/fastapi"] == expected_until
    assert wms["encode/httpx"] == expected_until

    for _, args in recorded_cmds:
        assert "--latest" not in args


def test_validation_failure_stops_downstream_and_preserves_checkpoints(tmp_path):
    cfg = load_config()
    fixture_dir = cfg.project_root / "tests" / "fixtures" / "sample_run"
    db_path = tmp_path / "warehouse" / "dag_fail.duckdb"
    processed_dir = tmp_path / "processed"

    # 1. Baseline successful run establishes watermarks at 2026-12-05T12:00:00Z
    github_pipeline.run_pipeline_stages(
        {
            "skip_extract_run_dir": str(fixture_dir),
            "db_path": str(db_path),
            "processed_dir": str(processed_dir),
        }
    )
    baseline_wms = get_watermarks(db_path)
    expected_baseline = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    assert baseline_wms["astral-sh/ruff"] == expected_baseline

    # 2. Second run has a newer commit ('9'*40) with invalid additions=-5 -> rolled back!
    corrupt_run = _make_incremental_run(
        fixture_dir, tmp_path / "corrupt_run", additions=-5, run_id="2026-12-06/corrupt_run"
    )
    with pytest.raises(RuntimeError, match="src\\.load"):
        github_pipeline.run_pipeline_stages(
            {
                "skip_extract_run_dir": str(corrupt_run),
                "db_path": str(db_path),
                "processed_dir": str(processed_dir),
            }
        )

    # Zero dirty rows remain in DuckDB, watermarks & marts remain untouched
    assert get_watermarks(db_path) == baseline_wms
    conn = connect_db(db_path, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM stg_commits").fetchone()[0] == 3
    assert conn.execute("SELECT MAX(full_date) FROM dim_date").fetchone()[0].isoformat() == "2026-12-05"
    conn.close()

    # 3. Subsequent valid run recovers automatically on the exact same DuckDB file
    recovery_run = _make_incremental_run(
        fixture_dir, tmp_path / "recovery_run", additions=5, run_id="2026-12-06/recovery_run"
    )
    github_pipeline.run_pipeline_stages(
        {
            "skip_extract_run_dir": str(recovery_run),
            "db_path": str(db_path),
            "processed_dir": str(processed_dir),
        }
    )
    assert get_watermarks(db_path)["astral-sh/ruff"] == datetime(
        2026, 12, 6, 12, 0, tzinfo=timezone.utc
    )
    conn = connect_db(db_path, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM stg_commits").fetchone()[0] == 4
    assert conn.execute("SELECT COUNT(*) FROM fact_file_change").fetchone()[0] == 6
    conn.close()


def test_transform_failure_preserves_checkpoints(tmp_path):
    cfg = load_config()
    fixture_dir = cfg.project_root / "tests" / "fixtures" / "sample_run"
    db_path = tmp_path / "warehouse" / "dag_tx_fail.duckdb"
    processed_dir = tmp_path / "processed"
    conf = {
        "skip_extract_run_dir": str(fixture_dir),
        "db_path": str(db_path),
        "processed_dir": str(processed_dir),
    }

    run_dir = github_pipeline.task_extract(pipeline_conf=conf)
    github_pipeline.task_load(run_dir=run_dir, pipeline_conf=conf)
    github_pipeline.task_validate(run_dir=run_dir, pipeline_conf=conf)
    github_pipeline.task_export(run_dir=run_dir, pipeline_conf=conf)

    # Remove exported Parquet partition before transform -> commit_state must not run
    shutil.rmtree(processed_dir / "file_changes" / "commit_month=2026-12")
    with pytest.raises(RuntimeError, match="src\\.transform"):
        github_pipeline.task_transform(pipeline_conf=conf)

    assert get_watermarks(db_path) == {}


@pytest.mark.skipif(
    not github_pipeline.AIRFLOW_AVAILABLE,
    reason="Apache Airflow is POSIX-only; verified inside WSL2/Linux environment",
)
def test_airflow_dagbag_import_and_dependencies():
    from airflow.models import DagBag

    dags_dir = str(github_pipeline.PROJECT_ROOT / "dags")
    dag_bag = DagBag(dag_folder=dags_dir, include_examples=False)
    assert dag_bag.import_errors == {}
    assert github_pipeline.DAG_ID in dag_bag.dags

    dag = dag_bag.get_dag(github_pipeline.DAG_ID)
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    assert str(dag.schedule_interval) == "0 2 * * *"

    assert tuple(dag.task_ids)  # non-empty
    assert set(dag.task_ids) == set(github_pipeline.TASK_ORDER)

    for prev_id, next_id in zip(
        github_pipeline.TASK_ORDER, github_pipeline.TASK_ORDER[1:]
    ):
        prev_task = dag.get_task(prev_id)
        next_task = dag.get_task(next_id)
        assert next_id in prev_task.downstream_task_ids
        assert prev_id in next_task.upstream_task_ids
