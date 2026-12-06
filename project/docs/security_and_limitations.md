# Step 12 — Security Controls, End-to-End Validation & Operational Limitations (R10)

Automated security enforcement and repository hygiene checks are implemented in [security.py](../src/security.py) (`python -m src.security`) and executed at the end of both the daily Airflow DAG (`apply_raw_retention_policy`) and GitHub Actions CI.

## 1. Security & Privacy Controls

| Control | Mechanism | Verification |
| --- | --- | --- |
| **Secrets management** | `GITHUB_TOKEN` stored only in gitignored `project/.env` (or optional Airflow Connection `github_api`); never logged, embedded in code/DAGs, or pushed to XComs | `git_secret_scan` scans all tracked files; log scans across `logs/` and `$AIRFLOW_HOME/logs/` found zero tokens |
| **Version-control exclusions** | Root `.gitignore` + `project/.gitignore` exclude `.env`, `.venv/`, `materials/`, `data/raw/*`, `data/processed/*`, `data/warehouse/*`, `*.duckdb*`, and `logs/*` | `git_tracked_hygiene` verifies all tracked paths via `git ls-files` |
| **Restricted raw directory** | `restrict_raw_directory()` removes broad inherited access (`BUILTIN\Users`) on Windows via `icacls /inheritance:r` (leaving owner, `SYSTEM`, `Administrators`) and sets `0700` on POSIX | `raw_dir_permissions` check + invoked automatically inside `RawRunWriter.__init__` and Airflow task `apply_raw_retention_policy` |
| **30-day raw retention** | `apply_raw_retention()` deletes dated `YYYY-MM-DD/` folders older than `raw_retention_days` (`30`) while preserving recent runs, non-dated folders, and any `status == "running"` run | `apply_raw_retention_policy` runs after watermark commit (`--apply-retention`) |
| **Data minimization (tutor rev. 2)** | `patch` text, commit messages, contributor names, emails, and account logins stay strictly in raw JSON; staging, Parquet, and marts retain only `patch_available` boolean | `schema_privacy`, `cleaned_parquet_privacy` (including diff-hunk scan), and `warehouse_privacy` |

## 2. Repository License Review

| Repository | Primary Language | License (SPDX) | Status | Notes |
| --- | --- | --- | --- | --- |
| `fastapi/fastapi` | Python | `MIT` | Approved | Permissive open-source license; metadata extraction via public GitHub REST API complies with terms |
| `encode/httpx` | Python | `BSD-3-Clause` | Approved | Permissive open-source license; no redistribution of proprietary source code |
| `astral-sh/ruff` | Rust | `MIT` | Approved | Permissive open-source license; raw responses kept locally, never republished |

Automated check `license_compliance` in `src.security` verifies all configured repositories in `config/settings.yaml` carry an approved permissive license.

## 3. Known Operational & Analytical Limitations

1. **Default-branch monitoring only:** Extracting `sha=<default_branch>` captures only commits reachable from each repository's default branch (`master` or `main`). Activity on feature branches, unmerged pull requests, or deleted tags is not observed unless merged into the default branch.
2. **Missing textual patches:** GitHub omits the `patch` field for binary files, oversized diffs, or generated blobs (observed in **540 of 4,578** records, or **11.80%**, in the Step 10 snapshot). Cleaned tables record `patch_available = false`; downstream scanners would need blob/git-object retrieval for those files.
3. **Git history rewrites (rebase / force-push):** Rewritten history can alter commit SHAs or drop previously observed commits. Because ingestion upserts by `(repository, commit_sha)`, orphaned prior SHAs remain in staging/marts unless re-synchronized via a clean rebuild.
4. **Timestamp-based incremental extraction (`since` / `until`):** GitHub filters `/commits` by committer timestamp. Backdated commits pushed late, or commits with skewed clocks outside the 48-hour overlap window (`overlap_hours: 48`), can be missed by normal incremental runs and require `--since` backfill recovery.
5. **Per-partition Parquet atomicity:** `src.export` swaps individual `commit_month=YYYY-MM/data.parquet` files atomically via `os.replace`, not as a single multi-partition snapshot across `commits/` and `file_changes/`. A mid-export crash can temporarily leave mixed partition versions until `src.export` is re-run.
6. **Approximate extension-only `file_category`:** `dim_file_type.file_category` uses deterministic SQL rules on file extensions alone (e.g., `Cargo.toml` maps to `configuration`; `Dockerfile` and `package-lock.json` map to `other`). It is an approximate grouping rather than content inspection.
7. **Changed-file record grain vs. security exposure:** Fact rows represent `(repository, commit_sha, filename)` change events, not unique files, commit counts, or actual credential exposure (leak detection and risk scoring are out of scope).

## 4. End-to-End Lifecycle & Failure-Recovery Validation

All six required Step 12 scenarios are verified end-to-end in [test_security_and_e2e.py](../tests/test_security_and_e2e.py) (`test_end_to_end_lifecycle_and_failure_recovery_simulation`) across all 8 pipeline stages:

1. **First execution:** Initial window extracted with raw `patch` + contributor metadata preserved unchanged in `data/raw/`, excluded from DuckDB, Parquet, and star schema; watermarks set to `until_1`.
2. **Repeated execution:** Re-running the identical raw extraction produces zero duplicate commits, file changes, or mart rows.
3. **Backfill:** Extracting an earlier October window (`mode="backfill"`) populates `commit_month=2026-10` Parquet and mart rows without altering incremental `high_water_mark` checkpoints.
4. **API failure:** A simulated HTTP 404 during detail retrieval produces `manifest["status"] == "failed"` (`is_loadable() == False`), blocking downstream loading and preserving existing data.
5. **Quality-check failure:** Loading a corrupted commit (`additions = -10`) fails inside `load --validate`, rolls back the DuckDB transaction with zero dirty rows persisted, stops downstream tasks, and leaves watermarks intact.
6. **Pipeline recovery & retention:** Re-running with valid data on the **same DuckDB and Parquet directories** (with zero manual database surgery) succeeds across all 8 stages, advances watermarks to `until_2`, purges expired (`>30` days) raw directories via `apply_raw_retention_policy`, and passes `run_security_audit`.
