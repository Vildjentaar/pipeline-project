-- Stakeholder Question 1: Daily change volume (R9).
-- Grain note: counts changed-file records (one per file per commit per repository),
-- not unique file paths, commit counts, or confirmed security exposures.
SELECT
    d.full_date,
    COUNT(*)::BIGINT AS changed_file_records,
    SUM(CASE WHEN f.patch_available THEN 1 ELSE 0 END)::BIGINT AS with_patch_records,
    SUM(CASE WHEN NOT f.patch_available THEN 1 ELSE 0 END)::BIGINT AS missing_patch_records,
    SUM(f.additions)::BIGINT AS total_additions,
    SUM(f.deletions)::BIGINT AS total_deletions,
    SUM(f.changes)::BIGINT AS total_line_changes
FROM fact_file_change f
INNER JOIN dim_date d
    ON f.date_id = d.date_id
GROUP BY d.full_date
ORDER BY d.full_date ASC;
