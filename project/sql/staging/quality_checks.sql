-- Step 6: Automated SQL data quality checks against DuckDB staging tables (R4).
-- Each SELECT returns one check row: (check_name, target_table, violation_count, details).
-- Any row with violation_count > 0 fails the mandatory quality gate.

-- 1. Completeness: essential identifiers, dates, paths, and counts are not null/blank.
SELECT
    'completeness' AS check_name,
    'stg_commits' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Null or blank identifiers, timestamps, or counts in stg_commits' AS details
FROM stg_commits
WHERE repository IS NULL OR trim(repository) = ''
   OR commit_sha IS NULL OR trim(commit_sha) = ''
   OR commit_timestamp IS NULL
   OR commit_date IS NULL
   OR commit_month IS NULL OR trim(commit_month) = ''
   OR parent_count IS NULL
   OR files_changed IS NULL
   OR total_additions IS NULL
   OR total_deletions IS NULL
   OR total_changes IS NULL
   OR run_id IS NULL OR trim(run_id) = ''

UNION ALL

SELECT
    'completeness' AS check_name,
    'stg_file_changes' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Null or blank identifiers, paths, dates, flags, or counts in stg_file_changes' AS details
FROM stg_file_changes
WHERE repository IS NULL OR trim(repository) = ''
   OR commit_sha IS NULL OR trim(commit_sha) = ''
   OR commit_timestamp IS NULL
   OR commit_date IS NULL
   OR commit_month IS NULL OR trim(commit_month) = ''
   OR filename IS NULL OR trim(filename) = ''
   OR file_extension IS NULL OR trim(file_extension) = ''
   OR status IS NULL OR trim(status) = ''
   OR additions IS NULL
   OR deletions IS NULL
   OR changes IS NULL
   OR patch_available IS NULL
   OR run_id IS NULL OR trim(run_id) = ''

UNION ALL

-- 2. Uniqueness: no duplicate composite keys.
SELECT
    'uniqueness' AS check_name,
    'stg_commits' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Duplicate (repository, commit_sha) composite keys in stg_commits' AS details
FROM (
    SELECT repository, commit_sha
    FROM stg_commits
    GROUP BY repository, commit_sha
    HAVING COUNT(*) > 1
)

UNION ALL

SELECT
    'uniqueness' AS check_name,
    'stg_file_changes' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Duplicate (repository, commit_sha, filename) composite keys in stg_file_changes' AS details
FROM (
    SELECT repository, commit_sha, filename
    FROM stg_file_changes
    GROUP BY repository, commit_sha, filename
    HAVING COUNT(*) > 1
)

UNION ALL

-- 3. Format: 40-character hexadecimal commit SHAs, YYYY-MM commit_month, owner/name repository.
SELECT
    'format' AS check_name,
    'stg_commits' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Invalid commit_sha hex format, commit_month, or repository format in stg_commits' AS details
FROM stg_commits
WHERE NOT regexp_matches(commit_sha, '^[0-9a-fA-F]{40}$')
   OR NOT regexp_matches(commit_month, '^[0-9]{4}-(0[1-9]|1[0-2])$')
   OR NOT regexp_matches(repository, '^[^/]+/[^/]+$')

UNION ALL

SELECT
    'format' AS check_name,
    'stg_file_changes' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Invalid commit_sha hex format, commit_month, or repository format in stg_file_changes' AS details
FROM stg_file_changes
WHERE NOT regexp_matches(commit_sha, '^[0-9a-fA-F]{40}$')
   OR NOT regexp_matches(commit_month, '^[0-9]{4}-(0[1-9]|1[0-2])$')
   OR NOT regexp_matches(repository, '^[^/]+/[^/]+$')

UNION ALL

-- 4. Valid range: change counts are non-negative.
SELECT
    'valid_range' AS check_name,
    'stg_commits' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Negative parent_count, files_changed, or change counts in stg_commits' AS details
FROM stg_commits
WHERE parent_count < 0
   OR files_changed < 0
   OR total_additions < 0
   OR total_deletions < 0
   OR total_changes < 0

UNION ALL

SELECT
    'valid_range' AS check_name,
    'stg_file_changes' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Negative additions, deletions, or changes in stg_file_changes' AS details
FROM stg_file_changes
WHERE additions < 0
   OR deletions < 0
   OR changes < 0

UNION ALL

-- 5. Temporal validity: timestamps between Git creation (2005-04-07) and now + 1 day,
--    and derived commit_date / commit_month match commit_timestamp in UTC.
SELECT
    'temporal_validity' AS check_name,
    'stg_commits' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Implausible commit_timestamp or inconsistent commit_date/commit_month in stg_commits' AS details
FROM stg_commits
WHERE commit_timestamp < TIMESTAMPTZ '2005-04-07 00:00:00+00'
   OR commit_timestamp > CURRENT_TIMESTAMP + INTERVAL '1 day'
   OR commit_date != CAST(commit_timestamp AT TIME ZONE 'UTC' AS DATE)
   OR commit_month != strftime(commit_date, '%Y-%m')

UNION ALL

SELECT
    'temporal_validity' AS check_name,
    'stg_file_changes' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Implausible commit_timestamp or inconsistent commit_date/commit_month in stg_file_changes' AS details
FROM stg_file_changes
WHERE commit_timestamp < TIMESTAMPTZ '2005-04-07 00:00:00+00'
   OR commit_timestamp > CURRENT_TIMESTAMP + INTERVAL '1 day'
   OR commit_date != CAST(commit_timestamp AT TIME ZONE 'UTC' AS DATE)
   OR commit_month != strftime(commit_date, '%Y-%m')

UNION ALL

-- 6a. Cross-table referential integrity: no orphan file changes and files_changed matches actual count.
SELECT
    'referential_integrity' AS check_name,
    'stg_file_changes' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'File changes referencing a (repository, commit_sha) missing from stg_commits' AS details
FROM stg_file_changes f
LEFT JOIN stg_commits c
    ON f.repository = c.repository AND f.commit_sha = c.commit_sha
WHERE c.commit_sha IS NULL

UNION ALL

SELECT
    'referential_integrity' AS check_name,
    'stg_commits' AS target_table,
    COUNT(*)::BIGINT AS violation_count,
    'Commits whose files_changed count does not match rows in stg_file_changes' AS details
FROM stg_commits c
LEFT JOIN (
    SELECT repository, commit_sha, COUNT(*)::INTEGER AS actual_files
    FROM stg_file_changes
    GROUP BY repository, commit_sha
) f
    ON c.repository = f.repository AND c.commit_sha = f.commit_sha
WHERE c.files_changed != COALESCE(f.actual_files, 0);
