# AIE 335 — Git Repository Data Pipeline for Sensitive Information Exposure Analysis

**Course:** AIE 335 — Data Pipelines and Infrastructure  
**Student:** Demirhan URAY (`20240809026`)  

A reproducible daily batch ELT data pipeline that extracts commit and file-change metadata from public GitHub repositories via the GitHub REST API, lands unmodified raw responses with SHA-256 manifests, loads incremental batches transactionally into DuckDB, enforces automated SQL and Python quality/privacy gates, publishes cleaned monthly-partitioned Parquet datasets, builds an analytical star schema, serves stakeholder SQL queries with `EXPLAIN` inspection, and coordinates execution via Apache Airflow and GitHub Actions CI.

> **Scope Boundary:** This system prepares Git repository activity data for future sensitive-information exposure analysis. **Leak detection algorithms, credential scanning, risk scores, incident classification, dashboards, machine learning, Docker, Spark, dbt, and cloud infrastructure are intentionally outside scope.** In accordance with the data-minimization privacy policy (R10), raw `patch` text, commit messages, and contributor identity fields (names, emails, account logins) remain strictly inside restricted local `data/raw/` storage and **never** enter DuckDB staging tables, Parquet outputs, or analytical marts (cleaned layers retain only the boolean `patch_available` flag).

---

## Table of Contents

1. [Requirements Traceability (R1–R10)](#1-requirements-traceability-r1r10)
2. [Monitored Repositories & Selection Rationale](#2-monitored-repositories--selection-rationale)
3. [Architecture Diagram & Repository Structure](#3-architecture-diagram--repository-structure)
4. [Installation & Clean-Clone Quickstart](#4-installation--clean-clone-quickstart)
5. [Configuration Reference](#5-configuration-reference)
6. [Data Model (Staging, Parquet & Star Schema)](#6-data-model-staging-parquet--star-schema)
7. [Automated Data Quality Gates](#7-automated-data-quality-gates)
8. [Incremental Strategy, Idempotency & Failure Recovery](#8-incremental-strategy-idempotency--failure-recovery)
9. [Analytical Serving Queries & EXPLAIN Summary](#9-analytical-serving-queries--explain-summary)
10. [Security, Privacy & Retention Policies (R10)](#10-security-privacy--retention-policies-r10)
11. [Known Operational & Analytical Limitations](#11-known-operational--analytical-limitations)
12. [AI Usage Disclosure](#12-ai-usage-disclosure)

---

## 1. Requirements Traceability (R1–R10)

| Req | Requirement | Implementation & Tests | Documentation |
| --- | --- | --- | --- |
| **R1** | Authenticated GitHub REST API exploration across 3 repositories | `src/explore_api.py`, `src/config.py` | [docs/api_exploration.md](docs/api_exploration.md) |
| **R2** | Robust paginated extraction, retries, rate limits & atomic raw JSON + manifest storage | `src/extract.py`, `src/raw_storage.py`, `tests/test_extract.py`, `tests/test_raw_storage.py` | [docs/api_exploration.md](docs/api_exploration.md) |
| **R3** | DuckDB incremental ingestion, high-water marks, overlap, idempotency & backfill | `sql/staging/create_tables.sql`, `src/load.py`, `tests/test_load.py` | — |
| **R4** | Automated SQL + Python quality checks, manifest reconciliation & fail-closed gate | `sql/staging/quality_checks.sql`, `src/validate.py`, `tests/test_validate.py` | — |
| **R5** | Reproducible configuration, `pytest` unit suite & GitHub Actions CI without secrets | `config/settings.yaml`, `requirements.txt`, `tests/fixtures/sample_run/`, `../.github/workflows/ci.yml` | [docs/demonstration_guide.md](docs/demonstration_guide.md) |
| **R6** | Scheduled Apache Airflow DAG coordinating CLI stages with retries, timeouts & logs | `dags/github_pipeline.py`, `tests/test_dag.py` | [docs/airflow_orchestration.md](docs/airflow_orchestration.md) |
| **R7** | Cleaned, privacy-compliant Parquet storage partitioned monthly (`commit_month`) | `src/export.py`, `tests/test_export.py` | — |
| **R8** | SQL star schema transformation (`dim_repository`, `dim_date`, `dim_file_type`, `fact_file_change`) | `sql/marts/build_star_schema.sql`, `sql/marts/validate_marts.sql`, `src/transform.py`, `tests/test_transform.py` | — |
| **R9** | Three stakeholder analytical SQL queries & DuckDB `EXPLAIN` plan analysis | `sql/queries/01_*.sql`, `02_*.sql`, `02b_*.sql`, `03_*.sql`, `src/serve.py`, `tests/test_serve.py` | [docs/analytical_serving.md](docs/analytical_serving.md) |
| **R10** | Secrets management, `.gitignore`, raw ACLs, 30-day retention, licenses, limitations & E2E validation | `src/security.py`, `tests/test_security_and_e2e.py`, `.gitignore`, `.env.example` | [docs/security_and_limitations.md](docs/security_and_limitations.md) |

---

## 2. Monitored Repositories & Selection Rationale

Configured declaratively in [`config/settings.yaml`](config/settings.yaml) (changing repositories does not require modifying code):

| Repository | Default Branch | Primary Language | SPDX License | Selection Rationale |
| --- | --- | --- | --- | --- |
| `fastapi/fastapi` | `master` | Python | `MIT` | High-activity Python web framework with frequent commits, documentation updates, and configuration changes. |
| `encode/httpx` | `master` | Python | `BSD-3-Clause` | Moderate-activity Python HTTP client library providing contrast in commit volume and file-type distribution, plus empty-window testing during quiet periods. |
| `astral-sh/ruff` | `main` | Rust | `MIT` | Very active Rust-based Python linter introducing multi-language extensions (`.rs`, `.py`, `.pyi`, `.snap`, `.md`, `.toml`) and large commits testing pagination and missing patches. |

---

## 3. Architecture Diagram & Repository Structure

### End-to-End Pipeline Architecture

```mermaid
flowchart TD
    API["GitHub REST API v2022-11-28 (commits and commit details)"] --> EXT["1. src.extract (Pagination, Backoff, Rate Limits)"]
    EXT --> RAW["2. src.raw_storage (Unmodified JSON + SHA-256 manifest.json in restricted data/raw)"]
    RAW --> LOAD["3. src.load --no-commit-state --validate (DuckDB Set-Based Upsert + Transactional Rollback)"]
    LOAD --> VAL["4. src.validate (SQL Quality Checks + Manifest / Raw Patch Reconciliation + Schema Privacy)"]
    VAL -->|"Fail (exit 1)"| HALT["Abort Pipeline — Staging Rolled Back, Watermarks Preserved"]
    VAL -->|"Pass"| EXP["5. src.export (Cleaned Allow-List + Monthly Partitioned ZSTD Parquet)"]
    EXP --> TRF["6. src.transform (Parquet Gate + Atomic Star Schema Build and Validation)"]
    TRF --> SRV["7. src.serve (3 Stakeholder SQL Queries + EXPLAIN Plan Analysis)"]
    SRV --> CMT["8. src.load --commit-state-only (Monotonic Window High-Water Mark Update)"]
    CMT --> SEC["9. src.security --enforce-permissions --apply-retention (Raw ACLs, Git/Token Audit, 30-Day Purge)"]

    AF["Apache Airflow 2.10.4 (dags/github_pipeline.py — 02:00 UTC, max_active_runs=1)"] -.->|"Coordinates via XCom run_dir"| EXT
    AF -.-> CMT
    AF -.-> SEC
    CI["GitHub Actions CI (.github/workflows/ci.yml — Offline Fixture + pytest)"] -.->|"Verifies without Token"| LOAD
```

### Repository Layout

```text
.
├── .github/workflows/ci.yml              # Offline GitHub Actions CI (pytest + 8-stage fixture run)
├── .gitignore                            # Root exclusions (materials/, .env, .venv, *.duckdb)
├── README.md                             # Repository landing page
└── project/
    ├── config/
    │   └── settings.yaml                 # API policy, 30d/48h baseline windows, paths, repository list
    ├── dags/
    │   ├── __init__.py
    │   └── github_pipeline.py            # Daily Apache Airflow DAG (8 tasks, XCom run_dir handoff)
    ├── data/
    │   ├── raw/                          # Gitignored restricted unmodified JSON + manifest.json
    │   ├── processed/                    # Gitignored cleaned monthly Parquet (commits/ & file_changes/)
    │   └── warehouse/                    # Gitignored DuckDB database (git_pipeline.duckdb)
    ├── docs/
    │   ├── airflow_orchestration.md      # WSL2/Linux Airflow setup, schedule & rollback verification
    │   ├── analytical_serving.md         # Stakeholder results, caveats & EXPLAIN plan interpretation
    │   ├── api_exploration.md            # Step 2 empirical REST API measurements
    │   ├── demonstration_guide.md        # Live walkthrough checklist & oral defense reference
    │   └── security_and_limitations.md   # R10 controls, license review, limitations & 6 E2E scenarios
    ├── logs/                             # Gitignored runtime extraction logs
    ├── sql/
    │   ├── staging/
    │   │   ├── create_tables.sql         # stg_commits, stg_file_changes, pipeline_state
    │   │   └── quality_checks.sql        # 6 SQL check categories (completeness -> referential integrity)
    │   ├── marts/
    │   │   ├── build_star_schema.sql     # dim_repository, dim_date, dim_file_type, fact_file_change
    │   │   └── validate_marts.sql        # Mart row reconciliation, grain, FK, category & measure checks
    │   └── queries/
    │       ├── 01_daily_change_volume.sql
    │       ├── 02_workload_distribution.sql
    │       ├── 02b_workload_by_extension.sql
    │       └── 03_patch_coverage.sql
    ├── src/
    │   ├── config.py                     # YAML + .env config loader (load_config)
    │   ├── explore_api.py                # Endpoint & payload structure probe
    │   ├── extract.py                    # Paginated, rate-limit-aware GitHub REST client & CLI
    │   ├── raw_storage.py                # Atomic JSON writer, SHA-256 manifest & reconciliation
    │   ├── load.py                       # Transactional set-based DuckDB loader & watermark manager
    │   ├── validate.py                   # SQL + Python quality gate & schema_privacy enforcer
    │   ├── export.py                     # Monthly ZSTD Parquet exporter & direct Parquet validator
    │   ├── transform.py                  # Parquet-gated, transactional star schema builder
    │   ├── serve.py                      # Analytical query runner & DuckDB EXPLAIN inspector
    │   └── security.py                   # R10 ACLs, 30-day raw retention & Git/warehouse audit
    ├── tests/
    │   ├── fixtures/sample_run/          # Sanitized 3-repo offline fixture dataset committed for CI
    │   ├── helpers.py                    # Shared test fixture builders
    │   ├── test_extract.py
    │   ├── test_raw_storage.py
    │   ├── test_load.py
    │   ├── test_validate.py
    │   ├── test_export.py
    │   ├── test_transform.py
    │   ├── test_serve.py
    │   ├── test_dag.py
    │   └── test_security_and_e2e.py
    ├── .env.example                      # Template for GITHUB_TOKEN (never commit .env)
    ├── .gitignore                        # Excludes .env, .venv, data/*, logs/*, *.duckdb*
    ├── pytest.ini
    ├── README.md                         # This technical reference
    └── requirements.txt                  # Pinned direct and transitive Python 3.12 dependencies
```

---

## 4. Installation & Clean-Clone Quickstart

### Prerequisites
- **Python 3.12** (`3.12.x`) and **Git**
- *(Optional, for live extraction)* A free GitHub Personal Access Token (`public_repo` / public read-only) increasing API limits from 60 to 5,000 requests/hour
- *(Optional, for Airflow DAG execution)* **Linux / WSL2** (`Ubuntu-24.04`), since Apache Airflow is POSIX-only

### Step 1 — Clone & Install Pinned Dependencies

From **Windows PowerShell**:
```powershell
git clone https://github.com/Vildjentaar/pipeline-project.git
cd pipeline-project/project
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

From **Linux / macOS / WSL2 Bash**:
```bash
git clone https://github.com/Vildjentaar/pipeline-project.git
cd pipeline-project/project
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Verify configuration loads cleanly without credentials:
```powershell
python -m src.config
```

### Mode A — Offline Reproduction Without a GitHub Token (Recommended First Check)

Every stage from DuckDB loading through analytical serving and security auditing can be reproduced from scratch on a clean clone using the committed sanitized fixture (`tests/fixtures/sample_run/`) and temporary output paths:

**Windows PowerShell** (run inside `project/`):
```powershell
python -m pytest -v

$DEMO = Join-Path $env:TEMP "aie335_offline_demo"
New-Item -ItemType Directory -Force -Path $DEMO | Out-Null
$DB = Join-Path $DEMO "demo.duckdb"
$OUT = Join-Path $DEMO "processed"

python -m src.load --run-dir tests/fixtures/sample_run --db $DB --no-commit-state --validate
python -m src.validate --run-dir tests/fixtures/sample_run --db $DB
python -m src.export --db $DB --output-dir $OUT --run-dir tests/fixtures/sample_run
python -m src.transform --db $DB --processed-dir $OUT
python -m src.serve --db $DB --include-extension-detail
python -m src.load --run-dir tests/fixtures/sample_run --db $DB --commit-state-only
python -m src.security --db $DB --processed-dir $OUT --enforce-permissions --apply-retention --dry-run
```

**Linux / macOS / WSL2 Bash** (run inside `project/`):
```bash
python -m pytest -v

DEMO_DIR="$(mktemp -d)"
python -m src.load --run-dir tests/fixtures/sample_run --db "$DEMO_DIR/demo.duckdb" --no-commit-state --validate
python -m src.validate --run-dir tests/fixtures/sample_run --db "$DEMO_DIR/demo.duckdb"
python -m src.export --db "$DEMO_DIR/demo.duckdb" --output-dir "$DEMO_DIR/processed" --run-dir tests/fixtures/sample_run
python -m src.transform --db "$DEMO_DIR/demo.duckdb" --processed-dir "$DEMO_DIR/processed"
python -m src.serve --db "$DEMO_DIR/demo.duckdb" --include-extension-detail
python -m src.load --run-dir tests/fixtures/sample_run --db "$DEMO_DIR/demo.duckdb" --commit-state-only
python -m src.security --db "$DEMO_DIR/demo.duckdb" --processed-dir "$DEMO_DIR/processed" --enforce-permissions --apply-retention --dry-run
rm -rf "$DEMO_DIR"
```

### Mode B — Live GitHub REST API Execution

1. Copy `.env.example` to `.env` inside `project/` and set your token:
   ```dotenv
   GITHUB_TOKEN=your_github_personal_access_token_here
   ```
2. Run the full live pipeline inside `project/`:
   ```powershell
   # Optional API probe (records response shapes and rate-limit observations)
   python -m src.explore_api --days 7

   # 1. Extract commits + commit details into data/raw/YYYY-MM-DD/run_NNN/
   python -m src.extract

   # 2. Load into DuckDB with transactional quality checks + advance high-water marks
   python -m src.load --latest --validate

   # 3. Export cleaned monthly-partitioned Parquet
   python -m src.export

   # 4. Validate Parquet outputs and rebuild star schema marts transactionally
   python -m src.transform

   # 5. Execute analytical stakeholder queries + EXPLAIN inspection
   python -m src.serve --include-extension-detail

   # 6. Enforce raw-dir ACLs, purge raw directories older than 30 days, and audit hygiene
   python -m src.security --enforce-permissions --apply-retention
   ```

**Historical backfill example** (preserves incremental `pipeline_state` watermarks):
```powershell
python -m src.extract --since 2026-11-01 --until 2026-11-15
python -m src.load --latest --backfill --validate
python -m src.export --months 2026-11
python -m src.transform
```

### Mode C — Scheduled Execution with Apache Airflow (Linux / WSL2)

Apache Airflow `2.10.4` runs in an isolated Python 3.12 virtualenv (`~/.venvs/aie335-airflow`) using official constraints so `project/requirements.txt` stays minimal and cross-platform:
- Schedule: **`0 2 * * *`** (`core.default_timezone = utc`, i.e., **02:00 UTC** / `05:00` Europe/Istanbul `UTC+3`), `catchup=False`, `max_active_runs=1`.
- Coordinates all 8 stages via `subprocess.run`, passing the exact `run_dir` through XCom (`--run-dir-out`), rolling back invalid loads before `COMMIT`, deferring `commit_high_water_marks` (`--commit-state-only`) until after serving succeeds, and finishing with `apply_raw_retention_policy`.
- Complete installation, scheduler verification, and rollback/recovery logs: [docs/airflow_orchestration.md](docs/airflow_orchestration.md).

---

## 5. Configuration Reference

All operational parameters live in [`config/settings.yaml`](config/settings.yaml):

| Section | Parameter | Value (Baseline) | Description |
| --- | --- | --- | --- |
| `github_api` | `base_url` | `https://api.github.com` | GitHub REST API base URL |
| `github_api` | `api_version` | `2022-11-28` | Pinned `X-GitHub-Api-Version` header |
| `github_api` | `per_page` / `detail_per_page` | `100` / `300` | Page sizes for commit lists and commit details |
| `github_api` | `connect_timeout_seconds` / `read_timeout_seconds` | `10` / `30` | HTTP connection and response timeouts |
| `github_api` | `request_pause_seconds` | `1.0` | Conservative minimum delay between requests |
| `github_api` | `max_retries` / `backoff_base_seconds` / `max_backoff_seconds` | `5` / `2.0` / `60.0` | Bounded exponential backoff (`2, 4, 8, 16, 32s`) on 429/5xx/timeouts |
| `github_api` | `max_rate_limit_wait_seconds` | `900` | Explicit abort threshold if reset wait exceeds 15 minutes |
| `extraction` | `initial_window_days` | `30` | Proposal baseline historical window on initial empty state (lower to `7` during rapid dev testing) |
| `extraction` | `overlap_hours` | `48` | Safety lookback overlap subtracted from `high_water_mark` (may be `24` in rapid dev) |
| `storage` | `raw_dir` / `processed_dir` | `data/raw` / `data/processed` | Local raw JSON and cleaned Parquet root directories |
| `storage` | `warehouse_path` / `logs_dir` | `data/warehouse/git_pipeline.duckdb` / `logs` | DuckDB warehouse file and runtime extraction logs |
| `storage` | `raw_retention_days` | `30` | Days after which dated raw run folders are purged |
| `storage` | `parquet_partition_by` | `commit_month` | Hive partition key (`YYYY-MM`) for Parquet exports |
| `repositories` | *(list)* | `fastapi`, `httpx`, `ruff` | Target `owner/name`, language, SPDX license, and rationale |

---

## 6. Data Model (Staging, Parquet & Star Schema)

### DuckDB Operational Staging (`sql/staging/create_tables.sql`)

| Table | Purpose | Primary / Unique Key | Notes |
| --- | --- | --- | --- |
| `stg_commits` | Cleaned commit-level activity metadata | `(repository, commit_sha)` | Stores UTC timestamp, `commit_date`, `commit_month`, `parent_count`, and change totals; excludes messages and authors |
| `stg_file_changes` | Cleaned per-file change metadata | `(repository, commit_sha, filename)` | Retains `file_extension`, `status`, line counts, and boolean `patch_available`; zero patch text or PII |
| `pipeline_state` | Incremental checkpoints per repository | `repository` | Tracks contiguous processed `high_water_mark` (`window_until`), latest `last_commit_timestamp`, run window, and status |

### Cleaned Partitioned Parquet (`src/export.py`)

Exported after passing `src.validate` into Hive-style monthly partitions using ZSTD compression and explicit cleaned column allow-lists:

```text
data/processed/
├── commits/commit_month=YYYY-MM/data.parquet
└── file_changes/commit_month=YYYY-MM/data.parquet
```

### Analytical Star Schema (`sql/marts/build_star_schema.sql`)

Fact grain: **one changed file per commit per repository** (`fact_file_change`). Three dimensions exceed the assignment minimum of two.

```mermaid
erDiagram
    DIM_REPOSITORY ||--o{ FACT_FILE_CHANGE : "repository_id"
    DIM_DATE ||--o{ FACT_FILE_CHANGE : "date_id"
    DIM_FILE_TYPE ||--o{ FACT_FILE_CHANGE : "file_type_id"

    DIM_REPOSITORY {
        INTEGER repository_id PK
        VARCHAR repository_name UK
        VARCHAR primary_language
    }

    DIM_DATE {
        INTEGER date_id PK
        DATE full_date UK
        INTEGER year
        INTEGER month
        INTEGER day
    }

    DIM_FILE_TYPE {
        INTEGER file_type_id PK
        VARCHAR extension UK
        VARCHAR file_category
    }

    FACT_FILE_CHANGE {
        INTEGER repository_id PK,FK
        INTEGER date_id FK
        INTEGER file_type_id FK
        VARCHAR commit_sha PK
        VARCHAR filename PK
        VARCHAR change_status
        INTEGER additions
        INTEGER deletions
        INTEGER changes
        BOOLEAN patch_available
    }
```

#### Approximate `dim_file_type.file_category` Classification Rules

`dim_file_type.file_category` (`VARCHAR NOT NULL`) is computed deterministically in SQL from file extensions, defaulting unknown or extensionless (`none`) files to `other` without introducing `NULL`:

| `file_category` | SQL Extension Mapping | Examples |
| --- | --- | --- |
| `test_snapshot` | `snap` | Insta/test snapshot files (`.snap`) |
| `documentation` | `md`, `rst`, `txt` | Markdown and plain text docs |
| `source_code` | `py`, `pyi`, `rs`, `js`, `jsx`, `ts`, `tsx`, `c`, `h`, `cpp`, `hpp`, `go`, `java`, `sh` | Application, library, and script source code |
| `configuration` | `yaml`, `yml`, `toml`, `ini`, `cfg` | CI workflows, `Cargo.toml`, `pyproject.toml` |
| `dependency_lock` | `lock` | `Cargo.lock`, `uv.lock` |
| `other` | Unrecognized extensions or `none` | `json`, `png`, `ipynb`, extensionless `Dockerfile` |

*Categorization caveat:* Extension-only classification is approximate — `.py` may contain tests or configuration, `.json` may contain config, test fixtures, or `package-lock.json`, and `Cargo.toml` maps to `configuration`. Filename-level rules are deliberately omitted to keep the dimension clean and deterministic.

---

## 7. Automated Data Quality Gates

Every quality violation prints `FAIL` with the exact violation count and aborts with non-zero exit code `1`:

| Stage | Module / SQL | Checks Enforced |
| --- | --- | --- |
| **Raw Manifest** | `src/raw_storage.py` | Pagination termination, discovered commits vs fetched detail count, SHA-256 checksums, `is_loadable()` (`status == "success"` and all repo reconciliations true) |
| **Staging SQL** | `sql/staging/quality_checks.sql` | `completeness` (non-null/non-blank IDs, paths, dates, counts), `uniqueness` (composite PKs), `format` (40-char hex SHAs, `YYYY-MM`, `owner/name`), `valid_range` (non-negative counts), `temporal_validity` (`2005-04-07` to `now + 1 day` + UTC date/month alignment), `referential_integrity` (`stg_file_changes` FK + `files_changed` reconciliation) |
| **Staging Python & Privacy** | `src/validate.py` | `schema_privacy` (rejects `patch`, `patch_text`, `commit_message`, `author*`, `committer*`, `email`, `login`, allowing only `patch_available`), `manifest_reconciliation`, and `patch_availability` exact boolean comparison against raw JSON |
| **Transactional Load Gate** | `src/load.py --validate` | Runs SQL + Python quality checks **inside** the DuckDB transaction before `COMMIT`; any failure executes `ROLLBACK` so zero invalid rows persist |
| **Parquet Export Gate** | `src/export.py` | Runs staging validation before writing, writes per-partition `.tmp` files, then verifies `validate_parquet_exports()` (privacy columns, partition purity, composite key uniqueness, FK integrity, row-count reconciliation) |
| **Star Schema Marts** | `src/transform.py` + `sql/marts/validate_marts.sql` | Invokes `validate_parquet_exports()` first, then rebuilds and runs `mart_row_reconciliation`, `mart_grain_uniqueness`, `mart_fk_*`, `mart_file_category_validity`, `mart_measure_validity`, and `schema_privacy` inside one DuckDB transaction |
| **Security & Hygiene** | `src/security.py` | `raw_dir_permissions`, `git_tracked_hygiene`, `git_secret_scan`, `license_compliance`, `cleaned_parquet_privacy` (including diff-hunk body scan), and `warehouse_privacy` |

---

## 8. Incremental Strategy, Idempotency & Failure Recovery

- **Per-repository contiguous checkpoints (`pipeline_state.high_water_mark`):** Each repository tracks `high_water_mark` as the upper bound (`window_until`) of the last successfully processed and validated UTC extraction window, while preserving the latest observed commit timestamp separately in `last_commit_timestamp`. This prevents quiet repositories (such as `encode/httpx` during inactive weeks) from repeatedly triggering widening historical scans.
- **48-hour overlap & gap prevention:** Incremental extractions compute `since = high_water_mark - 48h` to absorb delayed commit discovery or minor timestamp skew. Before advancing `pipeline_state`, `advance_watermarks()` verifies `window_since <= existing_high_water_mark` so an unprocessed gap can never be silently skipped.
- **Monotonic & backfill-safe checkpoints:** Explicit `--since` runs are stamped `mode: "backfill"` in `manifest.json` (`--backfill` on load) and never regress or overwrite incremental `high_water_mark` checkpoints.
- **Set-based idempotency:** Staging loads stage records into temporary tables and perform `INSERT ... ON CONFLICT DO UPDATE` on composite primary keys; Parquet partitions replace individual `commit_month=YYYY-MM/data.parquet` files atomically via `.tmp` + `os.replace`; star schema rebuilds execute inside a single DuckDB `BEGIN ... COMMIT` transaction.
- **Deferred Airflow commit & rollback recovery:** In production orchestration (`dags/github_pipeline.py`), `load_raw_to_duckdb` loads with `--no-commit-state --validate` (auto-rolling back corrupted runs) and `commit_high_water_marks` advances checkpoints only after export, transform, and serving all succeed. Manual cleanup for any targeted run is also supported via `python -m src.load --purge-run YYYY-MM-DD/run_NNN`.

---

## 9. Analytical Serving Queries & EXPLAIN Summary

Executed read-only via `python -m src.serve --include-extension-detail`:

1. **`sql/queries/01_daily_change_volume.sql`** — *How many changed files enter the potential inspection workload each day?*  
   Joins `fact_file_change` to `dim_date`, reporting daily changed-file records, `with_patch_records`, `missing_patch_records`, additions, deletions, and line changes.
2. **`sql/queries/02_workload_distribution.sql`** *(plus `02b_workload_by_extension.sql`)* — *Which repositories and file types produce the most changes?*  
   Joins `fact_file_change`, `dim_repository`, and `dim_file_type`, aggregating by `(repository_name, primary_language, file_category)` with a `SUM(COUNT(*)) OVER ()` window share.
3. **`sql/queries/03_patch_coverage.sql`** — *What proportion of file changes have no available textual patch?*  
   Uses `GROUP BY GROUPING SETS ((), (r.repository_name), (r.repository_name, ft.file_category))` for overall, per-repository, and per-category missing-patch rates.

**Observed Empirical Summary** *(see full tables & physical `EXPLAIN` trees in [docs/analytical_serving.md](docs/analytical_serving.md))*:
- **Step 10 Reference Snapshot** (341 commits, **4,578** changed-file records across 10 dates `2026-11-16`–`2026-12-05`):
  - Daily workload peaked on `2026-12-05` with **2,468** changed-file records (`2,468` vs `1,350` on `2026-12-04`).
  - `source_code` (45.30%) and `test_snapshot` (29.40%) together accounted for **74.70%** of changed-file records; `documentation` accounted for **22.08%** (predominantly `astral-sh/ruff`).
  - **540 of 4,578** changed-file records (**11.80%**) lacked a textual `patch` (driven by `.snap` at 22.73% and `.rs`/source at 9.93% in `astral-sh/ruff`), highlighting where downstream security scanners would need git-object/blob retrieval rather than inline diff patches.
- **Step 11 Live Airflow Incremental Run (`2026-12-06/run_001`)** grew the local DuckDB warehouse cleanly to **346 commits** and **4,604 changed-file records** across **11 dates** (`dim_repository=3`, `dim_file_type=17`).
- **`EXPLAIN` Execution Plan Takeaways:** DuckDB performs columnar projection pushdown (reading only required columns from `fact_file_change`), pushes predicates (`patch_available = true`, `file_category != 'test_snapshot'`) directly into `Seq Scan` operators, reorders hash joins on selective dimension filters, and executes a single-pass `Window` calculation after `Hash Group By`.

> **Interpretation Caveats:** (1) `file_category` is an approximate extension-only heuristic, not content inspection. (2) All counts/percentages operate at `fact_file_change` grain (changed-file records across commits), **not** unique files in a repository, commit counts, or actual credential exposure.

---

## 10. Security, Privacy & Retention Policies (R10)

Audit command: `python -m src.security --enforce-permissions --apply-retention` (passes 6/6 checks on clean repositories):

- **Secrets management:** `GITHUB_TOKEN` lives strictly in gitignored `project/.env` (loaded via `python-dotenv`, never printed to stdout/logs/XComs). `git_secret_scan` scans all Git-tracked files for leaked token prefixes (`ghp_`, `github_pat_`, `Authorization: Bearer ...`).
- **Git hygiene:** Both root `.gitignore` and `project/.gitignore` exclude `.env`, `.venv/`, `materials/`, `data/raw/*`, `data/processed/*`, `data/warehouse/*`, `*.duckdb*`, and `logs/*`. `git_tracked_hygiene` verifies `git ls-files`.
- **Restricted local raw directory:** `restrict_raw_directory()` removes broad inherited permissions (`BUILTIN\Users` / `Everyone`) via Windows `icacls /inheritance:r` (retaining current user, `SYSTEM`, and `Administrators`) and enforces `0700` on POSIX whenever `RawRunWriter` initializes or `src.security --enforce-permissions` runs.
- **30-day raw retention policy:** `apply_raw_retention()` deletes dated `YYYY-MM-DD/` directories older than `raw_retention_days: 30` (preserving recent runs, helper directories like `_exploration`, and any `status == "running"` run) and runs automatically as task 8 (`apply_raw_retention_policy`) of the Airflow DAG.
- **Privacy & permissive licenses:** Verified `MIT` and `BSD-3-Clause` compliance across all three monitored repositories (`license_compliance`), plus automated raw-only boundary checks (`warehouse_privacy`, `cleaned_parquet_privacy`). Full details and 6-scenario failure-recovery simulation results: [docs/security_and_limitations.md](docs/security_and_limitations.md).

---

## 11. Known Operational & Analytical Limitations

1. **Default-branch monitoring only:** Inspecting `sha=<default_branch>` omits feature branches, unmerged pull requests, and deleted tags until/unless merged into `master` or `main`.
2. **Missing textual patches (`patch_available = false`):** GitHub omits `patch` on binary blobs, generated assets, and very large diffs (~11.80% in Step 10 snapshot); downstream content scanners would need separate blob/git-object fetches.
3. **Git history rewrites (rebase / force-push):** Rewriting pushed history alters SHAs or drops prior commits; upsert-by-SHA pipelines preserve previously ingested orphaned SHAs unless rebuilt cleanly.
4. **Timestamp-based incremental boundaries (`since` / `until`):** Committer-timestamp filtering can miss backdated commits or severe clock skew exceeding the 48-hour overlap window (`--since` backfill handles recovery).
5. **Per-partition (not cross-partition) Parquet atomicity:** `src.export` swaps individual `commit_month=YYYY-MM/data.parquet` files atomically via `os.replace`. A mid-export failure after promoting a subset of partitions can temporarily mix old and new partition versions until `src.export` is re-run.
6. **Approximate extension-only `file_category`:** Extension rules cannot inspect content or filenames (e.g., `Cargo.toml` → `configuration`; `Dockerfile` / `package-lock.json` → `other`; test vs production `.py` share `source_code`).
7. **Activity preparation vs. exposure measurement:** Fact metrics measure commit file-change volume and patch availability, not confirmed secret leaks or vulnerability severity.

---

## 12. AI Usage Disclosure

In accordance with academic integrity and course transparency requirements:
- **Assistance Used:** Google Antigravity AI coding assistance was used iteratively during milestone planning review, Python module/test scaffolding (`src/`, `tests/`, `dags/`), DuckDB SQL query drafting (`sql/`), WSL2 Apache Airflow setup troubleshooting, and documentation structuring/editing (`README.md`, `docs/*.md`).
- **Verification & Ownership:** Every generated module, SQL query, quality gate, security control, test fixture, and documentation claim was directly executed, tested, inspected, and verified against live GitHub API responses, real DuckDB transactions, Windows/WSL2 `pytest` suites, real Apache Airflow `2.10.4` scheduler/DAG runs, and GitHub Actions CI. All architectural decisions, scope boundaries, and engineering trade-offs are understood and owned by the author (`Demirhan URAY`).
