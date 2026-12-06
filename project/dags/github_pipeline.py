"""Step 11 — Daily Apache Airflow DAG orchestrating the GitHub ELT pipeline (R6).

Coordinates the existing Python CLI modules without duplicating business logic:

    extract_github_data
      -> load_raw_to_duckdb (--no-commit-state)
      -> validate_staging_data
      -> export_partitioned_parquet
      -> build_star_schema
      -> execute_serving_queries
      -> commit_high_water_marks (--commit-state-only)

Key operational guarantees:
- ``max_active_runs=1`` prevents concurrent DuckDB writes across overlapping runs.
- Exact ``run_dir`` is passed via XCom (never ``--latest``) to avoid race conditions.
- Watermarks advance only in the final task after validation, Parquet export, star
  schema rebuild, and serving succeed.
- ``GITHUB_TOKEN`` is supplied via environment or optional Airflow Connection
  ``github_api`` and is never embedded in DAG code, task arguments, or logs.
- Imports cleanly both inside an Apache Airflow environment (Linux/WSL2) and in
  lightweight environments without Airflow installed (Windows/CI).
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import DEFAULT_CONFIG_PATH, load_config
from src.raw_storage import is_loadable

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    AIRFLOW_AVAILABLE = True
except ImportError:  # pragma: no cover - Windows / non-Airflow test environments
    DAG = None  # type: ignore[assignment]
    PythonOperator = None  # type: ignore[assignment]
    AIRFLOW_AVAILABLE = False

logger = logging.getLogger(__name__)

DAG_ID = "github_exposure_pipeline"
SCHEDULE = "0 2 * * *"  # Daily at 02:00 UTC
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
CATCHUP = False
MAX_ACTIVE_RUNS = 1
DEFAULT_PYTHON_BIN = sys.executable

TASK_ORDER: tuple[str, ...] = (
    "extract_github_data",
    "load_raw_to_duckdb",
    "validate_staging_data",
    "export_partitioned_parquet",
    "build_star_schema",
    "execute_serving_queries",
    "commit_high_water_marks",
    "apply_raw_retention_policy",
)


@dataclass(frozen=True)
class TaskSpec:
    retries: int
    retry_delay: timedelta
    execution_timeout: timedelta


# Extract uses a single task-level retry because src.extract already handles
# bounded HTTP backoff and rate-limit waits internally. Validate fails fast
# (retries=0) on deterministic quality violations.
TASK_SPECS: dict[str, TaskSpec] = {
    "extract_github_data": TaskSpec(
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=30),
    ),
    "load_raw_to_duckdb": TaskSpec(
        retries=0,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=10),
    ),
    "validate_staging_data": TaskSpec(
        retries=0,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=5),
    ),
    "export_partitioned_parquet": TaskSpec(
        retries=1,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=10),
    ),
    "build_star_schema": TaskSpec(
        retries=1,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=10),
    ),
    "execute_serving_queries": TaskSpec(
        retries=1,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=5),
    ),
    "commit_high_water_marks": TaskSpec(
        retries=2,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=5),
    ),
    "apply_raw_retention_policy": TaskSpec(
        retries=1,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=5),
    ),
}


@dataclass(frozen=True)
class RuntimePaths:
    config_path: Path
    db_path: Path
    raw_dir: Path
    processed_dir: Path


def _resolve_runtime_paths(conf: dict[str, Any] | None = None) -> RuntimePaths:
    """Resolve explicit absolute paths from config and optional dag_run.conf overrides."""
    conf = conf or {}
    config_path = (
        Path(conf["config_path"]).resolve()
        if conf.get("config_path")
        else DEFAULT_CONFIG_PATH.resolve()
    )
    cfg = load_config(config_path)
    db_path = (
        Path(conf["db_path"]).resolve()
        if conf.get("db_path")
        else cfg.storage.warehouse_path.resolve()
    )
    raw_dir = (
        Path(conf["raw_dir"]).resolve()
        if conf.get("raw_dir")
        else cfg.storage.raw_dir.resolve()
    )
    processed_dir = (
        Path(conf["processed_dir"]).resolve()
        if conf.get("processed_dir")
        else cfg.storage.processed_dir.resolve()
    )
    return RuntimePaths(
        config_path=config_path,
        db_path=db_path,
        raw_dir=raw_dir,
        processed_dir=processed_dir,
    )


def _subprocess_env() -> dict[str, str]:
    """Build isolated subprocess env without ever logging secret values."""
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = (
        f"{PROJECT_ROOT}{os.pathsep}{existing_pp}"
        if existing_pp
        else str(PROJECT_ROOT)
    )
    if not env.get("GITHUB_TOKEN") and AIRFLOW_AVAILABLE:
        try:  # Optional Airflow Connection lookup ("github_api")
            from airflow.hooks.base import BaseHook

            conn = BaseHook.get_connection("github_api")
            if conn and conn.password:
                env["GITHUB_TOKEN"] = conn.password
        except Exception:
            pass
    return env


def _run_module(
    module: str,
    args: list[str],
    python_bin: str | None = None,
) -> None:
    """Invoke ``python -m <module> ...`` in PROJECT_ROOT and stream output to Airflow logs."""
    exe = python_bin or DEFAULT_PYTHON_BIN
    cmd = [exe, "-m", module, *args]
    logger.info("Executing stage: %s %s", module, " ".join(args))
    proc = subprocess.run(
        cmd,
        cwd=str(PROJECT_ROOT),
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    for line in (proc.stdout or "").splitlines():
        logger.info("[%s] %s", module, line)
    for line in (proc.stderr or "").splitlines():
        level = logging.ERROR if proc.returncode != 0 else logging.INFO
        logger.log(level, "[%s] %s", module, line)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Stage {module} exited with non-zero code {proc.returncode}"
        )


def _extract_conf(context: dict[str, Any]) -> dict[str, Any]:
    dag_run = context.get("dag_run")
    if dag_run is not None and getattr(dag_run, "conf", None):
        return dict(dag_run.conf)
    return {}


def _pull_run_dir(context: dict[str, Any]) -> str:
    ti = context["ti"]
    run_dir = ti.xcom_pull(task_ids="extract_github_data")
    if not run_dir:
        raise RuntimeError("Missing run_dir XCom from extract_github_data")
    return str(run_dir)


# -- Task callables (shared by Airflow PythonOperators and local tests) ---


def task_extract(pipeline_conf: dict[str, Any] | None = None, **context: Any) -> str:
    merged_conf = pipeline_conf if pipeline_conf is not None else _extract_conf(context)
    paths = _resolve_runtime_paths(merged_conf)

    # Offline / failure-injection override for controlled DAG testing
    if merged_conf.get("skip_extract_run_dir"):
        run_dir = Path(merged_conf["skip_extract_run_dir"]).resolve()
        if not is_loadable(run_dir):
            raise RuntimeError(
                f"Configured skip_extract_run_dir is not loadable: {run_dir}"
            )
        logger.info("Using pre-staged raw run directory: %s", run_dir)
        return str(run_dir)

    with tempfile.TemporaryDirectory(prefix="aie335_run_dir_") as tmp:
        out_file = Path(tmp) / "run_dir.txt"
        args = [
            "--config",
            str(paths.config_path),
            "--db",
            str(paths.db_path),
            "--raw-dir",
            str(paths.raw_dir),
            "--run-dir-out",
            str(out_file),
        ]
        if merged_conf.get("repo"):
            args.extend(["--repo", str(merged_conf["repo"])])
        if merged_conf.get("since"):
            args.extend(["--since", str(merged_conf["since"])])
        if merged_conf.get("until"):
            args.extend(["--until", str(merged_conf["until"])])

        _run_module(
            "src.extract",
            args,
            python_bin=merged_conf.get("python_bin"),
        )
        if not out_file.exists():
            raise RuntimeError("src.extract succeeded without writing run_dir_out")
        run_dir = Path(out_file.read_text(encoding="utf-8").strip()).resolve()
        if not is_loadable(run_dir):
            raise RuntimeError(f"Extracted run is not loadable: {run_dir}")
        return str(run_dir)


def task_load(
    run_dir: str | None = None,
    pipeline_conf: dict[str, Any] | None = None,
    **context: Any,
) -> None:
    merged_conf = pipeline_conf if pipeline_conf is not None else _extract_conf(context)
    paths = _resolve_runtime_paths(merged_conf)
    resolved_run_dir = run_dir or _pull_run_dir(context)
    _run_module(
        "src.load",
        [
            "--config",
            str(paths.config_path),
            "--run-dir",
            resolved_run_dir,
            "--db",
            str(paths.db_path),
            "--no-commit-state",
            "--validate",
        ],
        python_bin=merged_conf.get("python_bin"),
    )


def task_validate(
    run_dir: str | None = None,
    pipeline_conf: dict[str, Any] | None = None,
    **context: Any,
) -> None:
    merged_conf = pipeline_conf if pipeline_conf is not None else _extract_conf(context)
    paths = _resolve_runtime_paths(merged_conf)
    resolved_run_dir = run_dir or _pull_run_dir(context)
    _run_module(
        "src.validate",
        [
            "--config",
            str(paths.config_path),
            "--run-dir",
            resolved_run_dir,
            "--db",
            str(paths.db_path),
        ],
        python_bin=merged_conf.get("python_bin"),
    )


def task_export(
    run_dir: str | None = None,
    pipeline_conf: dict[str, Any] | None = None,
    **context: Any,
) -> None:
    merged_conf = pipeline_conf if pipeline_conf is not None else _extract_conf(context)
    paths = _resolve_runtime_paths(merged_conf)
    resolved_run_dir = run_dir or _pull_run_dir(context)
    _run_module(
        "src.export",
        [
            "--config",
            str(paths.config_path),
            "--run-dir",
            resolved_run_dir,
            "--db",
            str(paths.db_path),
            "--output-dir",
            str(paths.processed_dir),
        ],
        python_bin=merged_conf.get("python_bin"),
    )


def task_transform(
    pipeline_conf: dict[str, Any] | None = None,
    **context: Any,
) -> None:
    merged_conf = pipeline_conf if pipeline_conf is not None else _extract_conf(context)
    paths = _resolve_runtime_paths(merged_conf)
    _run_module(
        "src.transform",
        [
            "--config",
            str(paths.config_path),
            "--db",
            str(paths.db_path),
            "--processed-dir",
            str(paths.processed_dir),
        ],
        python_bin=merged_conf.get("python_bin"),
    )


def task_serve(
    pipeline_conf: dict[str, Any] | None = None,
    **context: Any,
) -> None:
    merged_conf = pipeline_conf if pipeline_conf is not None else _extract_conf(context)
    paths = _resolve_runtime_paths(merged_conf)
    _run_module(
        "src.serve",
        [
            "--config",
            str(paths.config_path),
            "--db",
            str(paths.db_path),
            "--include-extension-detail",
        ],
        python_bin=merged_conf.get("python_bin"),
    )


def task_commit_state(
    run_dir: str | None = None,
    pipeline_conf: dict[str, Any] | None = None,
    **context: Any,
) -> None:
    merged_conf = pipeline_conf if pipeline_conf is not None else _extract_conf(context)
    paths = _resolve_runtime_paths(merged_conf)
    resolved_run_dir = run_dir or _pull_run_dir(context)
    _run_module(
        "src.load",
        [
            "--config",
            str(paths.config_path),
            "--run-dir",
            resolved_run_dir,
            "--db",
            str(paths.db_path),
            "--commit-state-only",
        ],
        python_bin=merged_conf.get("python_bin"),
    )


def task_retention(
    pipeline_conf: dict[str, Any] | None = None,
    **context: Any,
) -> None:
    merged_conf = pipeline_conf if pipeline_conf is not None else _extract_conf(context)
    paths = _resolve_runtime_paths(merged_conf)
    _run_module(
        "src.security",
        [
            "--config",
            str(paths.config_path),
            "--db",
            str(paths.db_path),
            "--raw-dir",
            str(paths.raw_dir),
            "--processed-dir",
            str(paths.processed_dir),
            "--enforce-permissions",
            "--apply-retention",
        ],
        python_bin=merged_conf.get("python_bin"),
    )


def run_pipeline_stages(pipeline_conf: dict[str, Any] | None = None) -> str:
    """Execute all 8 DAG tasks sequentially in-order (stops immediately on failure)."""
    conf = pipeline_conf or {}
    run_dir = task_extract(pipeline_conf=conf)
    task_load(run_dir=run_dir, pipeline_conf=conf)
    task_validate(run_dir=run_dir, pipeline_conf=conf)
    task_export(run_dir=run_dir, pipeline_conf=conf)
    task_transform(pipeline_conf=conf)
    task_serve(pipeline_conf=conf)
    task_commit_state(run_dir=run_dir, pipeline_conf=conf)
    task_retention(pipeline_conf=conf)
    return run_dir


def build_airflow_dag() -> Any:
    """Build the Apache Airflow DAG when Airflow is installed."""
    if not AIRFLOW_AVAILABLE:
        return None

    callables = {
        "extract_github_data": task_extract,
        "load_raw_to_duckdb": task_load,
        "validate_staging_data": task_validate,
        "export_partitioned_parquet": task_export,
        "build_star_schema": task_transform,
        "execute_serving_queries": task_serve,
        "commit_high_water_marks": task_commit_state,
        "apply_raw_retention_policy": task_retention,
    }

    with DAG(
        dag_id=DAG_ID,
        description=(
            "Daily batch ELT pipeline collecting public GitHub repository activity "
            "into DuckDB, partitioned Parquet, and analytical star schema marts."
        ),
        schedule=SCHEDULE,
        start_date=START_DATE,
        catchup=CATCHUP,
        max_active_runs=MAX_ACTIVE_RUNS,
        default_args={"owner": "aie335"},
        tags=["aie335", "github", "duckdb", "parquet"],
    ) as airflow_dag:
        operators = []
        for task_id in TASK_ORDER:
            spec = TASK_SPECS[task_id]
            operators.append(
                PythonOperator(
                    task_id=task_id,
                    python_callable=callables[task_id],
                    retries=spec.retries,
                    retry_delay=spec.retry_delay,
                    execution_timeout=spec.execution_timeout,
                )
            )

        for upstream, downstream in zip(operators, operators[1:]):
            upstream >> downstream

    return airflow_dag


dag = build_airflow_dag()
