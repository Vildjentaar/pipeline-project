# Step 11 — Apache Airflow Orchestration (R6)

Daily orchestration of the ELT pipeline is implemented in [github_pipeline.py](../dags/github_pipeline.py) (`DAG_ID = "github_exposure_pipeline"`). Airflow coordinates the existing CLI modules via `subprocess.run` rather than duplicating extraction, loading, validation, export, or SQL logic.

## Environment Isolation (Windows + WSL2 / Linux)

Because Apache Airflow requires a POSIX environment and brings a large dependency constraint tree, it is installed in an **isolated WSL2 (`Ubuntu-24.04`) Python 3.12 virtual environment** (`~/.venvs/aie335-airflow`) using Airflow's official constraints rather than modifying the pinned pipeline dependencies in `project/requirements.txt`:

```bash
python3 -m venv ~/.venvs/aie335-airflow
~/.venvs/aie335-airflow/bin/pip install --upgrade pip
~/.venvs/aie335-airflow/bin/pip install "apache-airflow==2.10.4" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.12.txt"
~/.venvs/aie335-airflow/bin/pip install duckdb==2.0.1 python-dotenv pytest

export AIRFLOW_HOME="$HOME/.airflow_aie335"
export AIRFLOW__CORE__DAGS_FOLDER="/mnt/c/Users/THALL1/Desktop/MENTHALL/PIPELINE_MATERIAL/PROJECT/project/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES="False"
airflow db migrate
```

On Windows, `dags/github_pipeline.py` gracefully degrades when `airflow` is not installed (`AIRFLOW_AVAILABLE = False`) so metadata, path isolation, deferred checkpointing, and failure-propagation tests still run locally and in GitHub Actions CI.

## DAG Flow & Task Configuration

```mermaid
flowchart TD
    A[extract_github_data] --> B[load_raw_to_duckdb --no-commit-state --validate]
    B --> C[validate_staging_data]
    C --> D[export_partitioned_parquet]
    D --> E[build_star_schema]
    E --> F[execute_serving_queries]
    F --> G[commit_high_water_marks --commit-state-only]
    G --> H[apply_raw_retention_policy --enforce-permissions --apply-retention]
```

- **Schedule & timezone:** `schedule="0 2 * * *"` runs daily at **02:00 UTC** (`core.default_timezone = utc`, equivalent to `05:00` Europe/Istanbul `UTC+3`), with `start_date=2026-12-01 UTC`, `catchup=False`, and `max_active_runs=1` (prevents concurrent DuckDB write locks).
- **Exact `run_dir` handoff (no `--latest`):** `extract_github_data` passes `--run-dir-out <tmpfile>` to `src.extract` and returns the resolved directory path via XCom. `load_raw_to_duckdb`, `validate_staging_data`, `export_partitioned_parquet`, and `commit_high_water_marks` pull that exact `run_dir` from XCom so overlapping runs or newer extractions can never hijack downstream tasks.
- **Transactional rollback & deferred checkpoint advancement:** `load_raw_to_duckdb` runs with `--no-commit-state --validate`, executing all quality and schema-privacy checks inside the DuckDB transaction before `COMMIT` so invalid records are rolled back automatically and never pollute staging for subsequent runs. High-water marks (`window_until`, paired with `last_commit_timestamp` and gap-prevention `window_since <= existing_high_water_mark`) advance **only** in the final task (`commit_high_water_marks` via `--commit-state-only`) after validation, Parquet export, star schema rebuild, and analytical serving all succeed.
- **Secrets management:** `GITHUB_TOKEN` is read from `project/.env` (or optionally an Airflow Connection `github_api`) inside the subprocess environment and is never embedded in DAG code, CLI arguments, XComs, or logs.

| Task ID | CLI Module | Retries | Retry Delay | Timeout | Role |
| --- | --- | ---: | --- | --- | --- |
| `extract_github_data` | `src.extract` | 1 | 5 min | 30 min | Conservative task retry (HTTP retries live inside `src.extract`) |
| `load_raw_to_duckdb` | `src.load --no-commit-state --validate` | 0 | 1 min | 10 min | Transactional staging upsert + quality rollback without advancing watermarks |
| `validate_staging_data` | `src.validate` | 0 | 1 min | 5 min | Fail fast on deterministic data-quality or privacy violations |
| `export_partitioned_parquet` | `src.export` | 1 | 1 min | 10 min | Pre-export check + atomic monthly Parquet partition replacement |
| `build_star_schema` | `src.transform` | 1 | 1 min | 10 min | Pre-transform Parquet gate + transactional mart rebuild |
| `execute_serving_queries` | `src.serve` | 1 | 1 min | 5 min | Stakeholder SQL queries + `EXPLAIN` plan verification |
| `commit_high_water_marks` | `src.load --commit-state-only` | 2 | 1 min | 5 min | Monotonically advance `pipeline_state` after all stages pass |
| `apply_raw_retention_policy` | `src.security --enforce-permissions --apply-retention` | 1 | 1 min | 5 min | Restrict `data/raw` permissions, run R10 audit, and purge raw runs > 30 days |

## Verification Results (Real Apache Airflow 2.10.4)

1. **DAGBag & unit tests (`pytest tests/test_dag.py -v` in WSL2 Airflow):** **6/6 passed** (`0` skipped, `dag_bag.import_errors == {}`).
2. **Scheduler & timetable recognition (`airflow dags reserialize` + `airflow scheduler --num-runs 2`):**
   - Confirmed `core.default_timezone: utc` (`Configured default timezone UTC`), `is_active: 1`, `schedule_interval: "0 2 * * *"`, `timetable_description: "At 02:00"`, `next_dagrun: 2026-12-05T02:00:00+00:00`, and `next_dagrun_create_after: 2026-12-06T02:00:00+00:00` (02:00 UTC / 05:00 TRT). Newly registered DAGs start `is_paused=1` until unpaused via `airflow dags unpause github_exposure_pipeline` (kept paused during development). Note: this verifies scheduler configuration and timetable parsing rather than observing an automatically triggered wall-clock 02:00 UTC execution.
3. **Failure rollback, checkpoint preservation & automatic recovery (core 7-task Step 11 DAG prior to Step 12 task 8 addition):**
   - Baseline Run 1 (`manual__2026-12-05T00:00:00+00:00`) succeeded across all 7 tasks (`stg_commits=3`, watermarks at `2026-12-05T12:00:00Z`).
   - Corrupted Run 2 (`manual__2026-12-07T00:00:00+00:00`, newer `2026-12-06T10:00:00Z` commit with `additions=-5`) rolled back automatically inside `load_raw_to_duckdb` (`Quality validation failed during transactional load (rolling back): valid_range(stg_file_changes:1)`), left `0` dirty rows in `stg_commits` (`count=3`), skipped downstream tasks, and preserved `2026-12-05T12:00:00Z` watermarks.
   - Recovery Run 3 (`manual__2026-12-08T00:00:00+00:00`, valid commit on the **exact same DuckDB file** with zero manual cleanup) succeeded across all 7 tasks (`stg_commits=4`, `fact_file_change=6`, watermarks cleanly advanced to `2026-12-06T12:00:00Z`).
4. **Live end-to-end Airflow execution (`airflow dags test github_exposure_pipeline 2026-12-06`, core 7-task Step 11 run; full 8-task DAG verified in `tests/test_dag.py` and `tests/test_security_and_e2e.py`):**
   - Extracted incremental overlap window (`2026-12-04` → `2026-12-06`) into `data/raw/2026-12-06/run_001` (`fastapi/fastapi`: 5 commits, `encode/httpx`: 0 commits, `astral-sh/ruff`: 90 commits / 91 detail pages, 13.1 MB).
   - All 7 tasks finished `success`, updating DuckDB to **346** commits (`stg_commits`) and **4,604** file changes (`stg_file_changes` / `fact_file_change` across **11** dates), and advancing `pipeline_state` uniform window `high_water_mark` to `2026-12-06T11:57:04Z` across all three repositories (`last_commit_timestamp`: `astral-sh/ruff` → `2026-12-06T02:22:47Z`, `fastapi/fastapi` → `2026-12-05T12:23:57Z`, `encode/httpx` → `NULL`).
   - Log scan across `$AIRFLOW_HOME/logs` confirmed zero leaked tokens or authorization headers.
