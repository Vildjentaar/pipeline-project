-- Step 9: Analytical star schema transformation from cleaned Parquet views (R8).
-- Expects temporary views ``cleaned_commits`` and ``cleaned_file_changes`` pointing
-- to the validated monthly-partitioned Parquet datasets under ``data/processed/``.
-- Executed inside a single DuckDB transaction so rebuilds are atomic and idempotent.

DROP TABLE IF EXISTS fact_file_change;
DROP TABLE IF EXISTS dim_file_type;
DROP TABLE IF EXISTS dim_date;
DROP TABLE IF EXISTS dim_repository;

CREATE TABLE dim_repository (
    repository_id     INTEGER PRIMARY KEY,
    repository_name   VARCHAR NOT NULL UNIQUE,
    primary_language  VARCHAR NOT NULL
);

CREATE TABLE dim_date (
    date_id    INTEGER PRIMARY KEY,
    full_date  DATE NOT NULL UNIQUE,
    year       INTEGER NOT NULL,
    month      INTEGER NOT NULL,
    day        INTEGER NOT NULL
);

-- Note: file_category is an approximate, extension-only classification.
-- Extension alone cannot distinguish e.g. .py tests/config, .json fixtures/metadata,
-- Cargo.toml (configuration), or package-lock.json / Dockerfile (other).
-- Filename-level classification is deliberately omitted to keep the dimension simple.
CREATE TABLE dim_file_type (
    file_type_id   INTEGER PRIMARY KEY,
    extension      VARCHAR NOT NULL UNIQUE,
    file_category  VARCHAR NOT NULL
);

CREATE TABLE fact_file_change (
    repository_id    INTEGER NOT NULL REFERENCES dim_repository(repository_id),
    date_id          INTEGER NOT NULL REFERENCES dim_date(date_id),
    file_type_id     INTEGER NOT NULL REFERENCES dim_file_type(file_type_id),
    commit_sha       VARCHAR NOT NULL,
    filename         VARCHAR NOT NULL,
    change_status    VARCHAR NOT NULL,
    additions        INTEGER NOT NULL,
    deletions        INTEGER NOT NULL,
    changes          INTEGER NOT NULL,
    patch_available  BOOLEAN NOT NULL,
    PRIMARY KEY (repository_id, commit_sha, filename)
);

-- Populate DIM_REPOSITORY deterministically
INSERT INTO dim_repository (repository_id, repository_name, primary_language)
SELECT
    ROW_NUMBER() OVER (ORDER BY repository_name)::INTEGER AS repository_id,
    repository_name,
    primary_language
FROM (
    SELECT
        repository AS repository_name,
        COALESCE(MAX(primary_language), 'Unknown') AS primary_language
    FROM cleaned_commits
    GROUP BY repository
)
ORDER BY repository_name;

-- Populate DIM_DATE with integer YYYYMMDD surrogate keys
INSERT INTO dim_date (date_id, full_date, year, month, day)
SELECT
    CAST(strftime(full_date, '%Y%m%d') AS INTEGER) AS date_id,
    full_date,
    EXTRACT(YEAR FROM full_date)::INTEGER AS year,
    EXTRACT(MONTH FROM full_date)::INTEGER AS month,
    EXTRACT(DAY FROM full_date)::INTEGER AS day
FROM (
    SELECT DISTINCT commit_date AS full_date
    FROM cleaned_commits
    UNION
    SELECT DISTINCT commit_date AS full_date
    FROM cleaned_file_changes
)
ORDER BY full_date;

-- Populate DIM_FILE_TYPE deterministically with approximate extension-based categories
INSERT INTO dim_file_type (file_type_id, extension, file_category)
SELECT
    ROW_NUMBER() OVER (ORDER BY extension)::INTEGER AS file_type_id,
    extension,
    CASE
        WHEN extension = 'snap' THEN 'test_snapshot'
        WHEN extension IN ('md', 'rst', 'txt') THEN 'documentation'
        WHEN extension IN (
            'py', 'pyi', 'rs', 'js', 'jsx', 'ts', 'tsx',
            'c', 'h', 'cpp', 'hpp', 'go', 'java', 'sh'
        ) THEN 'source_code'
        WHEN extension IN ('yaml', 'yml', 'toml', 'ini', 'cfg') THEN 'configuration'
        WHEN extension = 'lock' THEN 'dependency_lock'
        ELSE 'other'
    END AS file_category
FROM (
    SELECT DISTINCT file_extension AS extension
    FROM cleaned_file_changes
)
ORDER BY extension;

-- Populate FACT_FILE_CHANGE (grain: one changed file per commit per repository)
INSERT INTO fact_file_change (
    repository_id,
    date_id,
    file_type_id,
    commit_sha,
    filename,
    change_status,
    additions,
    deletions,
    changes,
    patch_available
)
SELECT
    r.repository_id,
    d.date_id,
    ft.file_type_id,
    fc.commit_sha,
    fc.filename,
    fc.status AS change_status,
    fc.additions,
    fc.deletions,
    fc.changes,
    fc.patch_available
FROM cleaned_file_changes fc
INNER JOIN dim_repository r
    ON fc.repository = r.repository_name
INNER JOIN dim_date d
    ON fc.commit_date = d.full_date
INNER JOIN dim_file_type ft
    ON fc.file_extension = ft.extension
ORDER BY r.repository_id, d.date_id, fc.commit_sha, fc.filename;
