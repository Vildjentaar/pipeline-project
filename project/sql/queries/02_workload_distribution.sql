-- Stakeholder Question 2: Workload distribution by repository and heuristic file category (R9).
-- Caveats:
-- 1. file_category is an approximate heuristic derived solely from file extensions,
--    not a definitive classification of file contents.
-- 2. pct_of_changed_file_records measures share of changed-file records, not unique
--    files, commit counts, or actual security exposure.
SELECT
    r.repository_name,
    r.primary_language,
    ft.file_category,
    COUNT(*)::BIGINT AS changed_file_records,
    SUM(f.additions)::BIGINT AS total_additions,
    SUM(f.deletions)::BIGINT AS total_deletions,
    SUM(f.changes)::BIGINT AS total_line_changes,
    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
        2
    )::DOUBLE AS pct_of_changed_file_records
FROM fact_file_change f
INNER JOIN dim_repository r
    ON f.repository_id = r.repository_id
INNER JOIN dim_file_type ft
    ON f.file_type_id = ft.file_type_id
GROUP BY r.repository_name, r.primary_language, ft.file_category
ORDER BY changed_file_records DESC, r.repository_name ASC, ft.file_category ASC;
