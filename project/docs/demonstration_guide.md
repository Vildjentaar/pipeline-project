# Step 13 — Final Demonstration Guide & Oral Walkthrough

Concise walkthrough reference for demonstrating all ten assignment requirements (**R1–R10**) cleanly in under 5 minutes without exposing secrets or raw patch/PII data.

---

## 1. Pre-Demo Safety Checklist

- Never display `project/.env` or print `GITHUB_TOKEN` on screen.
- Never inspect or scroll through raw `commit_details/*.json` `patch` payloads or author identity fields on camera (`data/raw/` is restricted locally and excluded from Git).
- Run all Python commands from `project/` with the `.venv` virtual environment active (`.\.venv\Scripts\Activate.ps1`).
- Keep the live Airflow DAG paused in development (`is_paused=1`) unless actively demonstrating an unpaused trigger.

---

## 2. Live Terminal Demonstration Script (~4 Minutes)

### Part A — Configuration, Privacy Boundary & Clean Offline Tests (~60s)
```powershell
# 1. Confirm YAML configuration loads independently of secrets/code
python -m src.config

# 2. Run the automated unit + E2E test suite
python -m pytest -q
```
*What to highlight:* 65 tests pass on Windows (`test_airflow_dagbag_import_and_dependencies` is the only Windows skip because Airflow is POSIX-only; all 10 Airflow/security tests run with 0 skips inside WSL2 `Ubuntu-24.04`).

### Part B — Reproducible Offline Fixture Pipeline (No API Token Needed, ~60s)
Demonstrates **R3, R4, R5, R7, R8, R9, R10** cleanly into `%TEMP%` without touching the populated production DuckDB file:
```powershell
$DEMO = Join-Path $env:TEMP "aie335_live_demo"
New-Item -ItemType Directory -Force -Path $DEMO | Out-Null
$DB = Join-Path $DEMO "demo.duckdb"
$OUT = Join-Path $DEMO "processed"

python -m src.load --run-dir tests/fixtures/sample_run --db $DB --no-commit-state --validate
python -m src.export --db $DB --output-dir $OUT --run-dir tests/fixtures/sample_run
python -m src.transform --db $DB --processed-dir $OUT
python -m src.serve --db $DB --include-extension-detail
python -m src.load --run-dir tests/fixtures/sample_run --db $DB --commit-state-only
python -m src.security --db $DB --processed-dir $OUT --enforce-permissions --apply-retention --dry-run
Remove-Item -Recurse -Force $DEMO
```

### Part C — Populated Live Warehouse, Serving & EXPLAIN (~60s)
Show the real pipeline output in `data/warehouse/git_pipeline.duckdb` (`346` commits, `4,604` changed-file records across `fastapi/fastapi`, `encode/httpx`, and `astral-sh/ruff` through the Step 11 Airflow run):
```powershell
# Run all 3 stakeholder analytical queries (+ 02b extension drill-down) & DuckDB EXPLAIN plans
python -m src.serve --include-extension-detail

# Run full R10 security, privacy, license, raw-ACL, and 30-day retention audit
python -m src.security --enforce-permissions --apply-retention --dry-run
```

### Part D — Real Apache Airflow `2.10.4` Verification (WSL2 `Ubuntu-24.04`, ~60s)
```bash
export AIRFLOW_HOME="$HOME/.airflow_aie335"
export AIRFLOW__CORE__DAGS_FOLDER="/mnt/c/Users/THALL1/Desktop/MENTHALL/PIPELINE_MATERIAL/PROJECT/project/dags"
/home/thall1/.venvs/aie335-airflow/bin/airflow dags show-dependencies
/home/thall1/.venvs/aie335-airflow/bin/airflow dags list-jobs -d github_exposure_pipeline
/home/thall1/.venvs/aie335-airflow/bin/pytest tests/test_dag.py tests/test_security_and_e2e.py -v
```

---

## 3. Component Explanation Map (R1–R10 Oral Defense Cheat Sheet)

| Requirement | Key Engineering Decision to Explain | Primary Files |
| --- | --- | --- |
| **R1 — API Exploration** | Commits endpoint returns no `files[]`; requires `1 + N` requests (`Link: rel="next"` pagination on both list and detail endpoints). Committer timestamps drive incremental bounds. | [`src/explore_api.py`](../src/explore_api.py), [`docs/api_exploration.md`](api_exploration.md) |
| **R2 — Robust Extraction & Raw Landing** | Bounded exponential backoff (`2–32s`, cap `60s`), `Retry-After` / `X-RateLimit-Reset`, `900s` abort threshold, `1s` pause; `.tmp` + `fsync` + `os.replace` writes + SHA-256 `manifest.json` + completeness reconciliation (`is_loadable`). | [`src/extract.py`](../src/extract.py), [`src/raw_storage.py`](../src/raw_storage.py) |
| **R3 — DuckDB Incremental Loading** | Set-based temp-table `INSERT ... ON CONFLICT DO UPDATE` (~1.7s vs ~55s row-by-row); `high_water_mark` tracks contiguous `window_until` (distinct from `last_commit_timestamp`), 48h overlap, gap-prevention check, and `--backfill` checkpoint isolation. | [`src/load.py`](../src/load.py), [`sql/staging/create_tables.sql`](../sql/staging/create_tables.sql) |
| **R4 — Quality Gates** | 6 deterministic SQL checks + `schema_privacy` + raw manifest/patch cross-checks executed transactionally **before** `COMMIT` in `load --validate` so bad runs roll back automatically. | [`src/validate.py`](../src/validate.py), [`sql/staging/quality_checks.sql`](../sql/staging/quality_checks.sql) |
| **R5 — Config, Tests & CI** | YAML + `.env` separation; sanitized 3-repo fixture lets GitHub Actions execute `pytest` + full 8-step pipeline with zero secrets or network API dependency. | [`config/settings.yaml`](../config/settings.yaml), [`../../.github/workflows/ci.yml`](../../.github/workflows/ci.yml) |
| **R6 — Apache Airflow** | 8-task daily DAG (`0 2 * * *` UTC, `max_active_runs=1`) passing exact `run_dir` via XCom (`--run-dir-out`), deferring `commit_high_water_marks` until after export/transform/serve, plus verified rollback & clean recovery. | [`dags/github_pipeline.py`](../dags/github_pipeline.py), [`docs/airflow_orchestration.md`](airflow_orchestration.md) |
| **R7 — Cleaned Parquet** | Hive-partitioned by `commit_month=YYYY-MM` with ZSTD compression; pre-export quality gate + direct post-export `validate_parquet_exports()`; per-partition atomic swap limitation documented. | [`src/export.py`](../src/export.py) |
| **R8 — Star Schema Marts** | Pre-transform Parquet gate + single-transaction rebuild of `dim_repository`, `dim_date`, `dim_file_type` (with approximate `file_category`), and `fact_file_change` (grain: changed file per commit per repo) + `validate_marts.sql`. | [`src/transform.py`](../src/transform.py), [`sql/marts/build_star_schema.sql`](../sql/marts/build_star_schema.sql) |
| **R9 — Analytical Serving** | Answers all 3 stakeholder workload & missing-patch (`11.80%`) questions; `EXPLAIN` shows projection/predicate pushdown, hash-join reordering, string compression & single-pass `Window`. | [`src/serve.py`](../src/serve.py), [`docs/analytical_serving.md`](analytical_serving.md) |
| **R10 — Security & Privacy** | Raw-only `patch` / PII boundary (`patch_available` boolean only downstream), `.gitignore` + `git_secret_scan`, Windows `icacls` / POSIX `0700` ACLs, 30-day raw purge, SPDX license audit (`MIT`, `BSD-3-Clause`), and 7 documented limitations. | [`src/security.py`](../src/security.py), [`docs/security_and_limitations.md`](security_and_limitations.md) |
