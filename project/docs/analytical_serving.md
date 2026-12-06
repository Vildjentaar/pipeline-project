# Step 10 — Analytical Serving & Query Execution Plan (R9)

Observed against `data/warehouse/git_pipeline.duckdb` (**4,578** changed-file records across **341** commits spanning `2026-11-16` to `2026-12-05`). Executed via:

```powershell
python -m src.serve --include-extension-detail
```

> **Scope note:** Serving answers the three stakeholder questions in SQL and inspects query execution plans via `EXPLAIN`. No dashboard, credential scanner, risk score, or machine learning model is implemented.

## Interpretation & Scope Caveats

1. **`file_category` is an extension-only heuristic:** `dim_file_type.file_category` is assigned deterministically from `extension` alone, not from file contents or full filenames (for example, `.py` files can include tests or configuration, `.json` can include fixtures or dependency locks, `Cargo.toml` maps to `configuration`, and `Dockerfile` maps to `other`).
2. **Metrics count changed-file records, not unique files or exposure:** The fact grain (`fact_file_change`) is one changed file per commit per repository. Reported counts and percentages (`pct_of_changed_file_records`) represent shares of changed-file records across commits — **not** unique file paths in a repository, commit counts, or actual security exposure.

## Stakeholder Queries & Observed Results

### 1. Daily change volume (`sql/queries/01_daily_change_volume.sql`)
*Stakeholder question: How many changed files enter the potential inspection workload each day?*

| `full_date` | `changed_file_records` | `with_patch_records` | `missing_patch_records` | `total_additions` | `total_deletions` | `total_line_changes` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `2026-11-16` | 9 | 9 | 0 | 27 | 36 | 63 |
| `2026-11-26` | 3 | 3 | 0 | 3 | 3 | 6 |
| `2026-11-28` | 3 | 3 | 0 | 24 | 34 | 58 |
| `2026-11-29` | 52 | 52 | 0 | 1,290 | 408 | 1,698 |
| `2026-11-30` | 124 | 124 | 0 | 3,488 | 781 | 4,269 |
| `2026-12-01` | 79 | 79 | 0 | 2,309 | 1,094 | 3,403 |
| `2026-12-02` | 167 | 165 | 2 | 3,706 | 1,865 | 5,571 |
| `2026-12-03` | 323 | 322 | 1 | 7,070 | 3,877 | 10,947 |
| `2026-12-04` | 1,350 | 1,305 | 45 | 78,223 | 78,792 | 157,015 |
| `2026-12-05` | 2,468 | 1,976 | 492 | 122,885 | 124,009 | 246,894 |

Across the 10 observed dates in the Step 5–10 snapshot, daily volume increased sharply in early December and reached its maximum on `2026-12-05` at **2,468** changed-file records (up from **1,350** on `2026-12-04`).

### 2. Workload distribution (`sql/queries/02_workload_distribution.sql`)
*Stakeholder question: Which repositories and file types produce the most changes?*

Aggregating by heuristic `file_category` provides a concise 14-row overview instead of displaying all 28 `(repository, extension)` combinations (the extension-level breakdown remains available via `02b_workload_by_extension.sql` / `--include-extension-detail`):

| `repository_name` | `primary_language` | `file_category` | `changed_file_records` | `total_line_changes` | `pct_of_changed_file_records` |
| --- | --- | --- | ---: | ---: | ---: |
| `astral-sh/ruff` | Rust | `source_code` | 2,034 | 85,343 | 44.43% |
| `astral-sh/ruff` | Rust | `test_snapshot` | 1,346 | 143,536 | 29.40% |
| `astral-sh/ruff` | Rust | `documentation` | 958 | 194,901 | 20.93% |
| `astral-sh/ruff` | Rust | `other` | 51 | 1,141 | 1.11% |
| `fastapi/fastapi` | Python | `documentation` | 47 | 732 | 1.03% |
| `astral-sh/ruff` | Rust | `configuration` | 42 | 1,387 | 0.92% |
| `fastapi/fastapi` | Python | `source_code` | 38 | 368 | 0.83% |
| `fastapi/fastapi` | Python | `configuration` | 24 | 565 | 0.52% |
| `astral-sh/ruff` | Rust | `dependency_lock` | 15 | 770 | 0.33% |
| `fastapi/fastapi` | Python | `dependency_lock` | 10 | 1,106 | 0.22% |
| `encode/httpx` | Python | `documentation` | 6 | 53 | 0.13% |
| `encode/httpx` | Python | `configuration` | 4 | 12 | 0.09% |
| `encode/httpx` | Python | `source_code` | 2 | 4 | 0.04% |
| `fastapi/fastapi` | Python | `other` | 1 | 6 | 0.02% |

Across all repositories, `source_code` (45.30%) and `test_snapshot` (29.40%) together account for **74.70%** of changed-file records, while `documentation` accounts for **22.08%** (mostly `astral-sh/ruff`).

### 3. Patch coverage (`sql/queries/03_patch_coverage.sql`)
*Stakeholder question: What proportion of file changes have no available textual patch?*

| `repository_name` | `file_category` | `changed_file_records` | `with_patch_records` | `missing_patch_records` | `missing_patch_pct` |
| --- | --- | ---: | ---: | ---: | ---: |
| `ALL_REPOSITORIES` | `ALL_CATEGORIES` | 4,578 | 4,038 | 540 | 11.80% |
| `astral-sh/ruff` | `ALL_CATEGORIES` | 4,446 | 3,907 | 539 | 12.12% |
| `fastapi/fastapi` | `ALL_CATEGORIES` | 120 | 119 | 1 | 0.83% |
| `encode/httpx` | `ALL_CATEGORIES` | 12 | 12 | 0 | 0.00% |
| `astral-sh/ruff` | `test_snapshot` | 1,346 | 1,040 | 306 | 22.73% |
| `astral-sh/ruff` | `source_code` | 2,034 | 1,832 | 202 | 9.93% |
| `astral-sh/ruff` | `documentation` | 958 | 932 | 26 | 2.71% |
| `astral-sh/ruff` | `configuration` | 42 | 37 | 5 | 11.90% |
| `fastapi/fastapi` | `dependency_lock` | 10 | 9 | 1 | 10.00% |

*(All remaining `(repository_name, file_category)` combinations had 0 missing-patch records.)*

---

## Query Execution Plan (`EXPLAIN`) Analysis

DuckDB's physical plans were captured for both the primary `02_workload_distribution.sql` query and a filtered non-snapshot inspectable-workload variant (`WHERE f.patch_available = TRUE AND ft.file_category != 'test_snapshot'`) to observe scans, joins, filters, and aggregations.

### Plan 1 — `02_workload_distribution.sql`

```text
╭─ Projection ──────────────────────────────╮
│ Projections:                              │
│ __internal_decompress_string(#0),         │
│ __internal_decompress_string(#1),         │
│ __internal_decompress_string(#2), #3, #4, │
│ #5, #6, #7                                │
│ ~32 rows                                  │
╰─────────────────────┬─────────────────────╯
╭─ Order By ──────────┴─────────────────────╮
│ Order By: changed_file_records DESC,      │
│           repository_name ASC,            │
│           file_category ASC               │
│ ~32 rows                                  │
╰─────────────────────┬─────────────────────╯
╭─ Window ────────────┴─────────────────────╮
│ Projections: sum(count_star()) OVER ()    │
│ ~32 rows                                  │
╰─────────────────────┬─────────────────────╯
╭─ Hash Group By ─────┴─────────────────────╮
│ Groups: #0, #1, #2                        │
│ Aggregates: count_star(), sum(#3),        │
│             sum(#4), sum(#5)              │
│ ~32 rows                                  │
╰─────────────────────┬─────────────────────╯
╭─ Hash Join ─────────┴─────────────────────╮
│ Join Type: INNER                          │
│ Conditions: file_type_id = file_type_id   │
│ ~4,578 rows                               │
╰─────────────────────┬─────────────────────╯
                      ├─────────────────────────────────────────────────────────────────────╮
╭─ Hash Join ─────────┴─────────────────────╮                          ╭─ Seq Scan ─────────┴───────────────────╮
│ Join Type: INNER                          │                          │ Table: git_pipeline.main.dim_file_type │
│ Conditions:                               │                          │ Type: Sequential Scan                  │
│ repository_id = repository_id             │                          │ Projections: file_type_id,             │
│ ~4,578 rows                               │                          │              file_category             │
╰─────────────────────┬─────────────────────╯                          │ ~17 rows                               │
                      ├─────────────────────────────────────────────╮  ╰────────────────────────────────────────╯
╭─ Seq Scan ──────────┴─────────────────────╮  ╭─ Seq Scan ─────────┴────────────────────╮
│ Table: git_pipeline.main.fact_file_change │  │ Table: git_pipeline.main.dim_repository │
│ Type: Sequential Scan                     │  │ Type: Sequential Scan                   │
│ Projections: repository_id, file_type_id, │  │ Projections: repository_id,             │
│              additions, deletions,        │  │              repository_name,           │
│              changes                      │  │              primary_language           │
│ ~4,578 rows                               │  │ ~3 rows                                 │
╰───────────────────────────────────────────╯  ╰─────────────────────────────────────────╯
```

### Plan 2 — Filtered Non-Snapshot Inspectable Workload

```text
╭─ Order By ────────────────────────────────╮
│ Order By: inspectable_file_records DESC   │
│ ~24 rows                                  │
╰─────────────────────┬─────────────────────╯
╭─ Hash Group By ─────┴─────────────────────╮
│ Groups: #0, #1, #2                        │
│ Aggregates: count_star(), sum(#3)         │
│ ~24 rows                                  │
╰─────────────────────┬─────────────────────╯
╭─ Hash Join ─────────┴─────────────────────╮
│ Join Type: INNER                          │
│ Conditions: repository_id = repository_id │
│ ~403 rows                                 │
╰─────────────────────┬─────────────────────╯
                      ├─────────────────────────────────────────────────────────────────────────────────────────╮
╭─ Hash Join ─────────┴─────────────────────╮                                              ╭─ Seq Scan ─────────┴────────────────────╮
│ Join Type: INNER                          │                                              │ Table: git_pipeline.main.dim_repository │
│ Conditions: file_type_id = file_type_id   │                                              │ Type: Sequential Scan                   │
│ ~403 rows                                 │                                              │ Projections: repository_id,             │
╰─────────────────────┬─────────────────────╯                                              │              repository_name            │
                      ├─────────────────────────────────────────────╮                      │ ~3 rows                                 │
╭─ Seq Scan ──────────┴─────────────────────╮  ╭─ Seq Scan ─────────┴───────────────────╮  ╰─────────────────────────────────────────╯
│ Table: git_pipeline.main.fact_file_change │  │ Table: git_pipeline.main.dim_file_type │
│ Type: Sequential Scan                     │  │ Type: Sequential Scan                  │
│ Projections: repository_id, file_type_id, │  │ Projections: file_type_id,             │
│              changes                      │  │              file_category, extension  │
│ Filters: patch_available = true           │  │ Filters:                               │
│ ~2,289 rows                               │  │ file_category != 'test_snapshot'       │
╰───────────────────────────────────────────╯  │ ~3 rows                                │
                                               ╰────────────────────────────────────────╯
```

### Plan Interpretation
- **Scans & Columnar Projection Pushdown:** DuckDB executes `Seq Scan` on `fact_file_change`, `dim_repository`, and `dim_file_type`, projecting **only** the referenced columns (e.g., skipping `commit_sha`, `filename`, `change_status`, and `date_id` completely in `02_workload_distribution.sql`).
- **Filters & Predicate Pushdown:** In Plan 2, DuckDB pushes `Filters: patch_available = true` directly into the `fact_file_change` scan and `Filters: file_category != 'test_snapshot'` directly into the `dim_file_type` scan before joining, avoiding unnecessary hash-probe work on excluded rows.
- **Joins & Join Reordering:** Because `dim_repository` (3 rows) and `dim_file_type` (17 rows) are tiny dimensions, DuckDB builds in-memory hash tables on the dimensions and streams `fact_file_change` through pipelined `INNER` `Hash Join` operators. Notice that in Plan 2, DuckDB reorders the joins to apply the selective `dim_file_type` filter (`file_type_id = file_type_id`) *before* joining `dim_repository`.
- **Aggregation, Windowing & Sorting:** Grouping strings are compressed into compact integer/hugeint representations (`__internal_compress_string_*`) prior to `Hash Group By` (`count_star()`, `sum()`), reducing the 4,578 fact rows to ~14–28 aggregated groups. In Plan 1, `Window` (`sum(count_star()) OVER ()`) computes the grand-total denominator in a single pass over the already-aggregated groups, followed by `Order By` and string decompression for display.
