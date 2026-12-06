-- Step 5: DuckDB operational staging tables and incremental checkpoint state (R3).
-- Security policy (R10): patch text, commit messages, and contributor identity fields
-- (names, emails, account logins) are intentionally excluded from all staging tables.

CREATE TABLE IF NOT EXISTS stg_commits (
    repository        VARCHAR NOT NULL,
    commit_sha        VARCHAR NOT NULL,
    default_branch    VARCHAR,
    primary_language  VARCHAR,
    commit_timestamp  TIMESTAMPTZ NOT NULL,
    commit_date       DATE NOT NULL,
    commit_month      VARCHAR NOT NULL,
    parent_count      INTEGER NOT NULL,
    files_changed     INTEGER NOT NULL,
    total_additions   INTEGER NOT NULL,
    total_deletions   INTEGER NOT NULL,
    total_changes     INTEGER NOT NULL,
    run_id            VARCHAR NOT NULL,
    loaded_at         TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (repository, commit_sha)
);

CREATE TABLE IF NOT EXISTS stg_file_changes (
    repository        VARCHAR NOT NULL,
    commit_sha        VARCHAR NOT NULL,
    commit_timestamp  TIMESTAMPTZ NOT NULL,
    commit_date       DATE NOT NULL,
    commit_month      VARCHAR NOT NULL,
    filename          VARCHAR NOT NULL,
    file_extension    VARCHAR NOT NULL,
    status            VARCHAR NOT NULL,
    additions         INTEGER NOT NULL,
    deletions         INTEGER NOT NULL,
    changes           INTEGER NOT NULL,
    patch_available   BOOLEAN NOT NULL,
    run_id            VARCHAR NOT NULL,
    loaded_at         TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (repository, commit_sha, filename)
);

CREATE TABLE IF NOT EXISTS pipeline_state (
    repository             VARCHAR PRIMARY KEY,
    high_water_mark        TIMESTAMPTZ,
    last_commit_timestamp  TIMESTAMPTZ,
    last_window_since      TIMESTAMPTZ,
    last_window_until      TIMESTAMPTZ,
    last_run_id            VARCHAR,
    last_status            VARCHAR NOT NULL,
    updated_at             TIMESTAMPTZ NOT NULL
);
