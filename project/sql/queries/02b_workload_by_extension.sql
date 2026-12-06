-- Companion detail query for Stakeholder Question 2: extension-level workload breakdown.
SELECT
    r.repository_name,
    ft.extension,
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
GROUP BY r.repository_name, ft.extension, ft.file_category
ORDER BY changed_file_records DESC, r.repository_name ASC, ft.extension ASC;
