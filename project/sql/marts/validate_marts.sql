-- Step 9: Post-build star schema integrity checks (R8).
-- Expects temporary view ``cleaned_file_changes`` and populated mart tables.
-- Any row with violation_count > 0 rolls back the mart build transaction.

-- 1. Row-count reconciliation: every cleaned file change must land in fact_file_change.
SELECT
    'mart_row_reconciliation' AS check_name,
    'fact_file_change' AS target_table,
    ABS(
        (SELECT COUNT(*) FROM fact_file_change)
        - (SELECT COUNT(*) FROM cleaned_file_changes)
    )::BIGINT AS violation_count,
    'fact_file_change row count matches cleaned_file_changes Parquet' AS details

UNION ALL

-- 2. Grain uniqueness: one changed file per commit per repository.
SELECT
    'mart_grain_uniqueness' AS check_name,
    'fact_file_change' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Duplicate (repository_id, commit_sha, filename) keys in fact_file_change' AS details
FROM (
    SELECT repository_id, commit_sha, filename
    FROM fact_file_change
    GROUP BY repository_id, commit_sha, filename
    HAVING COUNT(*) > 1
)

UNION ALL

-- 3. Referential integrity: every fact references valid dimension rows.
SELECT
    'mart_fk_repository' AS check_name,
    'fact_file_change' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'fact_file_change rows with missing dim_repository reference' AS details
FROM fact_file_change f
LEFT JOIN dim_repository r ON f.repository_id = r.repository_id
WHERE r.repository_id IS NULL

UNION ALL

SELECT
    'mart_fk_date' AS check_name,
    'fact_file_change' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'fact_file_change rows with missing dim_date reference' AS details
FROM fact_file_change f
LEFT JOIN dim_date d ON f.date_id = d.date_id
WHERE d.date_id IS NULL

UNION ALL

SELECT
    'mart_fk_file_type' AS check_name,
    'fact_file_change' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'fact_file_change rows with missing dim_file_type reference' AS details
FROM fact_file_change f
LEFT JOIN dim_file_type ft ON f.file_type_id = ft.file_type_id
WHERE ft.file_type_id IS NULL

UNION ALL

-- 4. Dimension category validity: non-null and within allowed approximate categories.
SELECT
    'mart_file_category_validity' AS check_name,
    'dim_file_type' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Null or unrecognized file_category values in dim_file_type' AS details
FROM dim_file_type
WHERE file_category IS NULL
   OR file_category NOT IN (
       'test_snapshot',
       'documentation',
       'source_code',
       'configuration',
       'dependency_lock',
       'other'
   )

UNION ALL

-- 5. Measure validity: non-negative integer counts and non-null patch_available.
SELECT
    'mart_measure_validity' AS check_name,
    'fact_file_change' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Negative or null measures in fact_file_change' AS details
FROM fact_file_change
WHERE additions IS NULL OR additions < 0
   OR deletions IS NULL OR deletions < 0
   OR changes IS NULL OR changes < 0
   OR patch_available IS NULL;
