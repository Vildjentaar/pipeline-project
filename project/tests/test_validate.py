import dataclasses
from datetime import datetime, timezone

import pytest

from src.extract import extract_repository
from src.load import (
    commit_run_watermarks,
    connect_db,
    get_watermarks,
    load_run,
    main as load_main,
)
from src.raw_storage import RawRunWriter
from src.validate import (
    ValidationError,
    check_columns_privacy,
    main as validate_main,
    validate_database,
)
from tests.helpers import client_for, make_response, pause_free_cfg


@pytest.fixture
def loaded_env(tmp_path):
    """Create a valid raw run and load it into a fresh DuckDB database."""
    c = pause_free_cfg()
    cfg = dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            raw_dir=tmp_path / "raw",
            warehouse_path=tmp_path / "warehouse" / "test.duckdb",
        ),
    )
    repo = cfg.repositories[0]
    since = datetime(2026, 12, 1, tzinfo=timezone.utc)
    until = datetime(2026, 12, 5, tzinfo=timezone.utc)
    sha1 = "a" * 40
    sha2 = "b" * 40

    responses = [
        make_response(body={"default_branch": "master", "language": "Python"}),
        make_response(body=[{"sha": sha1}, {"sha": sha2}]),
        make_response(
            body={
                "sha": sha1,
                "commit": {
                    "committer": {"name": "Alice", "email": "a@example.com", "date": "2026-12-03T10:00:00Z"},
                    "author": {"name": "Alice", "email": "a@example.com", "date": "2026-12-03T10:00:00Z"},
                    "message": "Initial commit",
                },
                "parents": [{"sha": "0" * 40}],
                "stats": {"additions": 10, "deletions": 2, "total": 12},
                "files": [
                    {
                        "filename": "fastapi/routing.py",
                        "status": "modified",
                        "additions": 10,
                        "deletions": 2,
                        "changes": 12,
                        "patch": "@@ -1,2 +1,10 @@\n+code",
                    },
                    {
                        "filename": "docs/logo.png",
                        "status": "added",
                        "additions": 0,
                        "deletions": 0,
                        "changes": 0,
                    },
                ],
            }
        ),
        make_response(
            body={
                "sha": sha2,
                "commit": {
                    "committer": {"name": "Bob", "email": "b@example.com", "date": "2026-12-04T15:00:00Z"},
                    "author": {"name": "Bob", "email": "b@example.com", "date": "2026-12-04T15:00:00Z"},
                    "message": "Second commit",
                },
                "parents": [{"sha": sha1}],
                "stats": {"additions": 3, "deletions": 1, "total": 4},
                "files": [
                    {
                        "filename": "README.md",
                        "status": "modified",
                        "additions": 3,
                        "deletions": 1,
                        "changes": 4,
                        "patch": "@@ -1 +1,3 @@\n+docs",
                    }
                ],
            }
        ),
    ]

    writer = RawRunWriter(cfg, since, until, now=until, mode="initial")
    writer.start()
    client, _, _ = client_for(cfg, responses)
    res = extract_repository(client, cfg, repo, since, until, sink=writer.sink)
    writer.finalize([res], expected_repositories=1)

    load_run(writer.run_dir, cfg)
    return cfg, writer.run_dir


def test_valid_data_passes_all_quality_gates(loaded_env):
    cfg, run_dir = loaded_env
    report = validate_database(cfg, run_dir=run_dir)
    assert report.passed is True
    assert report.failed_checks == []
    check_names = {c.name for c in report.checks}
    assert {
        "completeness",
        "uniqueness",
        "format",
        "valid_range",
        "temporal_validity",
        "referential_integrity",
        "reconciliation",
        "patch_availability",
        "schema_privacy",
    }.issubset(check_names)


def test_completeness_failure_on_blank_filename(loaded_env):
    cfg, run_dir = loaded_env
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute("UPDATE stg_file_changes SET filename = '   ' WHERE filename = 'README.md'")
    conn.close()

    report = validate_database(cfg, run_dir=run_dir)
    assert report.passed is False
    assert any(c.name == "completeness" and not c.passed for c in report.checks)


def test_uniqueness_failure_on_duplicate_keys(loaded_env):
    cfg, _ = loaded_env
    conn = connect_db(cfg.storage.warehouse_path)
    # Recreate stg_commits without PK constraint and insert a duplicate row
    conn.execute("CREATE TABLE stg_commits_dup AS SELECT * FROM stg_commits")
    conn.execute("INSERT INTO stg_commits_dup SELECT * FROM stg_commits LIMIT 1")
    conn.execute("DROP TABLE stg_commits")
    conn.execute("ALTER TABLE stg_commits_dup RENAME TO stg_commits")
    conn.close()

    report = validate_database(cfg)
    assert report.passed is False
    assert any(
        c.name == "uniqueness" and c.target == "stg_commits" and not c.passed
        for c in report.checks
    )


def test_format_failure_on_invalid_sha(loaded_env):
    cfg, _ = loaded_env
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute("UPDATE stg_commits SET commit_sha = 'not-hex-sha' WHERE commit_sha = ?", ["b" * 40])
    conn.close()

    report = validate_database(cfg)
    assert report.passed is False
    assert any(c.name == "format" and not c.passed for c in report.checks)


def test_valid_range_failure_on_negative_additions(loaded_env):
    cfg, _ = loaded_env
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute("UPDATE stg_file_changes SET additions = -5 WHERE filename = 'README.md'")
    conn.close()

    report = validate_database(cfg)
    assert report.passed is False
    assert any(c.name == "valid_range" and not c.passed for c in report.checks)


def test_temporal_validity_failure_on_implausible_timestamp(loaded_env):
    cfg, _ = loaded_env
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute(
        "UPDATE stg_commits SET commit_timestamp = TIMESTAMPTZ '1999-01-01 00:00:00+00' "
        "WHERE commit_sha = ?",
        ["b" * 40],
    )
    conn.close()

    report = validate_database(cfg)
    assert report.passed is False
    assert any(c.name == "temporal_validity" and not c.passed for c in report.checks)


def test_reconciliation_failure_on_missing_loaded_commit(loaded_env):
    cfg, run_dir = loaded_env
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute("DELETE FROM stg_file_changes WHERE commit_sha = ?", ["b" * 40])
    conn.execute("DELETE FROM stg_commits WHERE commit_sha = ?", ["b" * 40])
    conn.close()

    report = validate_database(cfg, run_dir=run_dir)
    assert report.passed is False
    assert any(c.name == "reconciliation" and not c.passed for c in report.checks)


def test_patch_availability_failure_on_flipped_flag(loaded_env):
    cfg, run_dir = loaded_env
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute(
        "UPDATE stg_file_changes SET patch_available = NOT patch_available "
        "WHERE filename = 'docs/logo.png'"
    )
    conn.close()

    report = validate_database(cfg, run_dir=run_dir)
    assert report.passed is False
    assert any(c.name == "patch_availability" and not c.passed for c in report.checks)


def test_schema_privacy_failure_on_forbidden_columns(loaded_env):
    cfg, _ = loaded_env
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute("ALTER TABLE stg_file_changes ADD COLUMN patch VARCHAR")
    conn.execute("ALTER TABLE stg_commits ADD COLUMN author_email VARCHAR")
    conn.close()

    report = validate_database(cfg)
    assert report.passed is False
    privacy_failures = [c for c in report.checks if c.name == "schema_privacy" and not c.passed]
    assert len(privacy_failures) == 2

    # Direct helper check allows patch_available while rejecting patch/author_email
    assert check_columns_privacy(["repository", "patch_available"], "t").passed is True
    assert check_columns_privacy(["repository", "patch"], "t").passed is False


def test_cli_exit_codes_for_valid_and_corrupted_data(loaded_env):
    cfg, run_dir = loaded_env
    rc_ok = validate_main(["--db", str(cfg.storage.warehouse_path), "--run-dir", str(run_dir)])
    assert rc_ok == 0

    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute("UPDATE stg_file_changes SET deletions = -1 WHERE filename = 'README.md'")
    conn.close()

    rc_fail = validate_main(["--db", str(cfg.storage.warehouse_path), "--run-dir", str(run_dir)])
    assert rc_fail == 1


def test_missing_database_raises_validation_error(loaded_env, tmp_path):
    cfg, _ = loaded_env
    with pytest.raises(ValidationError):
        validate_database(cfg, db_path=tmp_path / "does_not_exist.duckdb")


def test_failed_quality_gate_does_not_advance_watermark(loaded_env):
    """Checkpoint safety: a failing quality gate must leave pipeline_state unchanged."""
    cfg, _ = loaded_env
    repo = cfg.repositories[0]
    hwm_before = get_watermarks(cfg.storage.warehouse_path)
    assert hwm_before[repo.full_name] == datetime(2026, 12, 4, 15, 0, tzinfo=timezone.utc)

    # Create a newer run with a Dec 5 commit
    since_2 = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)
    until_2 = datetime(2026, 12, 5, 18, 0, tzinfo=timezone.utc)
    sha3 = "c" * 40
    responses_2 = [
        make_response(body={"default_branch": "master", "language": "Python"}),
        make_response(body=[{"sha": sha3}]),
        make_response(
            body={
                "sha": sha3,
                "commit": {
                    "committer": {"name": "Alice", "email": "a@example.com", "date": "2026-12-05T12:00:00Z"},
                    "author": {"name": "Alice", "email": "a@example.com", "date": "2026-12-05T12:00:00Z"},
                    "message": "Newer commit",
                },
                "parents": [{"sha": "b" * 40}],
                "stats": {"additions": 5, "deletions": 0, "total": 5},
                "files": [
                    {
                        "filename": "fastapi/new_feature.py",
                        "status": "added",
                        "additions": 5,
                        "deletions": 0,
                        "changes": 5,
                        "patch": "@@ -0,0 +1,5 @@\n+code",
                    }
                ],
            }
        ),
    ]
    writer = RawRunWriter(cfg, since_2, until_2, now=until_2, mode="incremental")
    writer.start()
    client, _, _ = client_for(cfg, responses_2)
    res = extract_repository(client, cfg, repo, since_2, until_2, sink=writer.sink)
    writer.finalize([res], expected_repositories=1)

    # Step 1: Load WITHOUT committing state
    load_run(writer.run_dir, cfg, commit_state=False)
    assert get_watermarks(cfg.storage.warehouse_path) == hwm_before

    # Step 2: Corrupt loaded data so the quality gate fails
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute(
        "UPDATE stg_file_changes SET additions = -10 WHERE commit_sha = ?", [sha3]
    )
    conn.close()

    # Step 3: Gate fails -> watermark MUST NOT be committed
    rc_validate = validate_main(
        ["--db", str(cfg.storage.warehouse_path), "--run-dir", str(writer.run_dir)]
    )
    assert rc_validate == 1
    assert get_watermarks(cfg.storage.warehouse_path) == hwm_before

    # Step 4: Repair corruption, re-validate (passes), then commit watermarks
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute(
        "UPDATE stg_file_changes SET additions = 5 WHERE commit_sha = ?", [sha3]
    )
    conn.close()
    assert (
        validate_main(
            ["--db", str(cfg.storage.warehouse_path), "--run-dir", str(writer.run_dir)]
        )
        == 0
    )
    commit_run_watermarks(writer.run_dir, cfg)
    hwm_after = get_watermarks(cfg.storage.warehouse_path)
    assert hwm_after[repo.full_name] == datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)


def test_committed_fixture_end_to_end_load_validate_commit(tmp_path):
    """Verify the committed sanitized fixture passes the exact CI load->validate->commit flow."""
    cfg = pause_free_cfg()
    fixture_dir = cfg.project_root / "tests" / "fixtures" / "sample_run"
    db_path = tmp_path / "ci_test.duckdb"

    assert load_main(["--run-dir", str(fixture_dir), "--db", str(db_path), "--no-commit-state"]) == 0
    assert get_watermarks(db_path) == {}
    assert validate_main(["--run-dir", str(fixture_dir), "--db", str(db_path)]) == 0
    assert load_main(["--run-dir", str(fixture_dir), "--db", str(db_path), "--commit-state-only"]) == 0

    wms = get_watermarks(db_path)
    assert set(wms.keys()) == {"fastapi/fastapi", "encode/httpx", "astral-sh/ruff"}
    assert wms["fastapi/fastapi"] == datetime(2026, 12, 5, 9, 30, tzinfo=timezone.utc)
    assert wms["encode/httpx"] == datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    assert wms["astral-sh/ruff"] == datetime(2026, 12, 4, 18, 45, tzinfo=timezone.utc)
