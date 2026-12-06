-- Stakeholder Question 3: Patch coverage / missing textual patch proportion (R9).
-- Reports overall total, per-repository subtotals, and per-(repository, file_category) breakdown.
SELECT
    COALESCE(r.repository_name, 'ALL_REPOSITORIES') AS repository_name,
    COALESCE(ft.file_category, 'ALL_CATEGORIES') AS file_category,
    COUNT(*)::BIGINT AS changed_file_records,
    SUM(CASE WHEN f.patch_available THEN 1 ELSE 0 END)::BIGINT AS with_patch_records,
    SUM(CASE WHEN NOT f.patch_available THEN 1 ELSE 0 END)::BIGINT AS missing_patch_records,
    ROUND(
        100.0 * SUM(CASE WHEN NOT f.patch_available THEN 1 ELSE 0 END) / COUNT(*),
        2
    )::DOUBLE AS missing_patch_pct
FROM fact_file_change f
INNER JOIN dim_repository r
    ON f.repository_id = r.repository_id
INNER JOIN dim_file_type ft
    ON f.file_type_id = ft.file_type_id
GROUP BY GROUPING SETS (
    (),
    (r.repository_name),
    (r.repository_name, ft.file_category)
)
ORDER BY
    GROUPING(r.repository_name) DESC,
    GROUPING(ft.file_category) DESC,
    missing_patch_records DESC,
    repository_name ASC,
    file_category ASC;
