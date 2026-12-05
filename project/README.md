# AIE 335 — Git Repository Data Pipeline for Sensitive Information Exposure Analysis

Daily batch ELT pipeline collecting commit and file-change metadata from public GitHub repositories via the GitHub REST API, loading incrementally into DuckDB, exporting cleaned monthly-partitioned Parquet datasets, and modeling an analytical star schema.

> **Scope note:** This pipeline prepares repository activity data for future sensitive-information exposure analysis. Leak detection, risk scoring, and security incident classification are intentionally outside scope. Patch text is preserved only in restricted raw JSON storage and is never included in cleaned tables or analytical marts.

## Monitored Repositories

| Repository | Primary Language | License | Selection Rationale |
| --- | --- | --- | --- |
| `fastapi/fastapi` | Python | MIT | High-activity Python web framework with frequent commits, documentation updates, and configuration changes. |
| `encode/httpx` | Python | BSD-3-Clause | Moderate-activity Python HTTP client library providing contrast in commit volume and file-type distribution. |
| `astral-sh/ruff` | Rust | MIT | Very active Rust-based Python linter introducing multi-language file extensions and large commits. |

## Project Setup (Step 1)

1. **Create and activate the Python 3.12 virtual environment** (from `project/`):
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
2. **Configure environment variables**:
   - Copy `.env.example` to `.env` (if not already present).
   - Set `GITHUB_TOKEN` to a free GitHub Personal Access Token (public read-only access).
   - `.env` is excluded from Git via `.gitignore`.
3. **Verify configuration loading**:
   ```powershell
   python -m src.config
   ```

## Configuration Baseline

All pipeline settings live in `config/settings.yaml`:
- **Development defaults:** `initial_window_days: 7`, `overlap_hours: 24`.
- **Final production baseline:** `initial_window_days: 30`, `overlap_hours: 48`, monthly Parquet partitions (`commit_month`).

## Step 2 — API exploration

Explore the GitHub commit endpoints (pagination, timestamps, file metadata, patch availability) from `project/`:
```powershell
python -m src.explore_api            # optional: --days N --repo owner/name --no-samples
```
Findings: [docs/api_exploration.md](docs/api_exploration.md). Outputs go to gitignored `logs/` and `data/raw/_exploration/`.

## Step 3 — Robust extraction

```powershell
python -m src.extract                              # default window (initial_window_days)
python -m src.extract --since 2026-11-01           # backfill
python -m src.extract --since 2026-11-01 --until 2026-11-15 --repo encode/httpx
python -m pytest -q                                # unit tests
```

Policy (`config/settings.yaml`): connect/read timeouts 10 s / 30 s; 1 s pause between requests; up to 5 retries with exponential backoff 2, 4, 8, 16, 32 s (capped at 60 s) for timeouts, connection errors, HTTP 429 and 5xx; `Retry-After` and `X-RateLimit-Reset` are honoured for rate-limit 403/429 responses; secondary-limit 403s wait the maximum backoff; required waits above 900 s abort explicitly; other 4xx fail immediately. Commit lists and commit details are paginated via `Link: rel="next"`. A repository run is `success` only if every discovered commit has its detail retrieved. Exit code 0 means all repositories succeeded, 1 otherwise. Logs go to `logs/extract_<timestamp>.log` (no tokens or patch text).

## Step 4 — Raw storage and manifest

By default, `python -m src.extract` writes every successful API response body byte-for-byte into a dated, run-specific folder under `data/raw/` (pass `--no-store` for a dry run):

```text
data/raw/
└── YYYY-MM-DD/
    └── run_001/
        ├── fastapi/fastapi/
        │   ├── repo.json
        │   ├── commits/page_0001.json
        │   └── commit_details/<sha>_p001.json
        ├── encode/httpx/...
        ├── astral-sh/ruff/...
        └── manifest.json
```

- **Atomic writes:** Each response and `manifest.json` is written to a `.tmp` file, flushed with `os.fsync`, and renamed via `os.replace` so partial files are never visible.
- **Manifest & reconciliation:** `manifest.json` starts with `status: "running"` and is finalized with extraction intervals, timestamps, request/page/record counts, response sizes, per-file SHA-256 checksums, and per-repository reconciliation checks (pagination terminated, details match discovered commits, stored files/records match counters).
- **Loadability contract:** Incomplete or failed runs are marked `status: "failed"` (or remain `"running"` on crash) and are excluded from downstream DuckDB loading via `is_loadable(run_dir)`.

## Step 5 — DuckDB loading and incremental processing

Load a completed raw run into DuckDB (`data/warehouse/git_pipeline.duckdb`) from `project/`:

```powershell
python -m src.load --run-dir data/raw/2026-12-05/run_001   # load a specific run
python -m src.load --latest                               # load the newest loadable run
python -m src.load --run-dir ... --backfill               # historical load (state untouched)
python -m src.load --run-dir ... --no-commit-state        # defer watermark commit until validation
```

- **Operational tables (`sql/staging/create_tables.sql`):**
  - `stg_commits` — unique key `(repository, commit_sha)`
  - `stg_file_changes` — unique key `(repository, commit_sha, filename)` (retains only `patch_available` boolean; excludes patch text, commit messages, and contributor identities)
  - `pipeline_state` — unique key `(repository)` storing each repository's independent UTC `high_water_mark`
- **Incrementality:** Subsequent `python -m src.extract` runs (without `--since`) query `pipeline_state` and compute `since = high_water_mark - overlap_hours` independently per repository.
- **Idempotency:** Composite primary keys and `INSERT ... ON CONFLICT DO UPDATE` prevent duplicates when reloading identical or overlapping runs.
- **Backfill protection:** Explicit `--since` runs are tagged `mode: "backfill"` in `manifest.json`; `load.py` skips modifying `pipeline_state` for backfills and enforces monotonic high-water marks so older runs can never regress incremental checkpoints.

## Step 6 — Automated data quality checks

Run the automated SQL + Python quality gate from `project/`:

```powershell
python -m src.validate --run-dir data/raw/2026-12-05/run_001   # full SQL + manifest + raw patch checks
python -m src.validate --latest                               # reconcile against newest loadable run
python -m src.validate                                        # SQL + schema privacy checks on DuckDB
```

- **SQL checks (`sql/staging/quality_checks.sql`):** completeness (no null/blank identifiers, paths, dates, counts), uniqueness (composite keys), format (40-char hex SHAs, `YYYY-MM` months, `owner/name`), valid range (non-negative counts), temporal validity (timestamps between `2005-04-07` and `now + 1 day`, consistent UTC `commit_date`/`commit_month`), and cross-table referential integrity.
- **Python + raw cross-checks (`src/validate.py`):** schema privacy (`schema_privacy` rejects patch-text, commit-message, or contributor-identity columns while allowing `patch_available`), manifest/raw record reconciliation, and exact `patch_available` verification against the original raw JSON responses.
- **Fail-closed gate:** Any failed check prints `FAIL` with the violation count and exits with code `1` to halt downstream publication and watermark advancement.

## Step 7 — Unit testing and continuous integration

GitHub Actions (`.github/workflows/ci.yml` at the repository root) runs automatically on every push and pull request without `.env`, API credentials, or live GitHub API calls:

1. Sets up **Python 3.12** with `working-directory: project`.
2. Installs pinned direct and transitive dependencies from `project/requirements.txt`.
3. Verifies `python -m src.config` loads cleanly without credentials.
4. Runs the full unit test suite (`python -m pytest -v`) covering pagination, retries/rate limits, raw storage & manifests, idempotency, incremental overlap, backfills, schema privacy, quality gate failures, and checkpoint safety.
5. Executes the standalone gated pipeline against the committed sanitized fixture dataset (`tests/fixtures/sample_run/`) using a fresh temporary DuckDB database:
   ```powershell
   python -m src.load --run-dir tests/fixtures/sample_run --db ci_test.duckdb --no-commit-state
   python -m src.validate --run-dir tests/fixtures/sample_run --db ci_test.duckdb
   python -m src.load --run-dir tests/fixtures/sample_run --db ci_test.duckdb --commit-state-only
   ```
   A failing test or quality check exits non-zero, failing the workflow and preventing watermark advancement.




