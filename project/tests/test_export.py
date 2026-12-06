import dataclasses
from datetime import datetime, timezone

import duckdb
import pytest

from src.export import (
    CLEAN_COMMITS_COLUMNS,
    CLEAN_FILE_CHANGES_COLUMNS,
    ExportError,
    export_parquet,
    main as export_main,
)
from src.extract import extract_repository
from src.load import connect_db, load_run
from src.raw_storage import RawRunWriter
from tests.helpers import client_for, make_response, pause_free_cfg


@pytest.fixture
def export_env(tmp_path):
    """Create a valid multi-month raw run loaded into a fresh DuckDB warehouse."""
    c = pause_free_cfg()
    cfg = dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            raw_dir=tmp_path / "raw",
            processed_dir=tmp_path / "processed",
            warehouse_path=tmp_path / "warehouse" / "test.duckdb",
        ),
    )
    repo = cfg.repositories[0]
    since = datetime(2026, 11, 20, tzinfo=timezone.utc)
    until = datetime(2026, 12, 5, tzinfo=timezone.utc)
    sha_nov = "1" * 40
    sha_dec = "2" * 40

    responses = [
        make_response(body={"default_branch": "master", "language": "Python"}),
        make_response(body=[{"sha": sha_nov}, {"sha": sha_dec}]),
        make_response(
            body={
                "sha": sha_nov,
                "commit": {
                    "committer": {"name": "Alice", "email": "a@example.com", "date": "2026-11-29T10:00:00Z"},
                    "author": {"name": "Alice", "email": "a@example.com", "date": "2026-11-29T10:00:00Z"},
                    "message": "November commit message (must not appear in Parquet)",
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
                        "patch": "@@ -1,2 +1,10 @@\n+SECRET=should_not_be_exported",
                    }
                ],
            }
        ),
        make_response(
            body={
                "sha": sha_dec,
                "commit": {
                    "committer": {"name": "Bob", "email": "b@example.com", "date": "2026-12-04T15:00:00Z"},
                    "author": {"name": "Bob", "email": "b@example.com", "date": "2026-12-04T15:00:00Z"},
                    "message": "December commit message",
                },
                "parents": [{"sha": sha_nov}],
                "stats": {"additions": 3, "deletions": 1, "total": 4},
                "files": [
                    {
                        "filename": "docs/logo.png",
                        "status": "added",
                        "additions": 0,
                        "deletions": 0,
                        "changes": 0,
                    },
                    {
                        "filename": "README.md",
                        "status": "modified",
                        "additions": 3,
                        "deletions": 1,
                        "changes": 4,
                        "patch": "@@ -1 +1,3 @@\n+docs",
                    },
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


def test_initial_export_creates_clean_monthly_partitions(export_env):
    cfg, run_dir = export_env
    summary = export_parquet(cfg, run_dir=run_dir)

    assert summary.passed is True
    assert summary.months_exported == ("2026-11", "2026-12")

    out = cfg.storage.processed_dir
    for ds in ("commits", "file_changes"):
        for month in ("2026-11", "2026-12"):
            assert (out / ds / f"commit_month={month}" / "data.parquet").exists()

    # Verify ACTUAL Parquet schemas contain only cleaned columns (no patch text / PII)
    conn = duckdb.connect()
    try:
        commits_cols = [
            r[0]
            for r in conn.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{(out / 'commits').as_posix()}/**/*.parquet', hive_partitioning=true)"
            ).fetchall()
        ]
        fc_cols = [
            r[0]
            for r in conn.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{(out / 'file_changes').as_posix()}/**/*.parquet', hive_partitioning=true)"
            ).fetchall()
        ]
        assert tuple(commits_cols) == CLEAN_COMMITS_COLUMNS
        assert tuple(fc_cols) == CLEAN_FILE_CHANGES_COLUMNS
        forbidden = {"patch", "message", "author", "committer", "email", "login"}
        assert forbidden.isdisjoint(set(commits_cols))
        assert forbidden.isdisjoint(set(fc_cols))

        # Verify patch_available accuracy directly in Parquet
        rows = conn.execute(
            f"SELECT filename, file_extension, patch_available, commit_month "
            f"FROM read_parquet('{(out / 'file_changes').as_posix()}/**/*.parquet', hive_partitioning=true) "
            f"ORDER BY filename"
        ).fetchall()
        assert rows == [
            ("README.md", "md", True, "2026-12"),
            ("docs/logo.png", "png", False, "2026-12"),
            ("fastapi/routing.py", "py", True, "2026-11"),
        ]
    finally:
        conn.close()


def test_repeated_export_is_idempotent_and_replaces_stale_files(export_env):
    cfg, run_dir = export_env
    export_parquet(cfg, run_dir=run_dir)

    # Drop a stale extra parquet file inside a partition to verify clean replacement
    stale = cfg.storage.processed_dir / "file_changes" / "commit_month=2026-12" / "stale.parquet"
    stale.write_bytes(b"stale")

    summary2 = export_parquet(cfg, run_dir=run_dir)
    assert summary2.passed is True
    assert not stale.exists()

    # Exactly one Parquet file per partition, no duplicated rows
    fc_files = list((cfg.storage.processed_dir / "file_changes").rglob("*.parquet"))
    assert len(fc_files) == 2

    conn = duckdb.connect()
    try:
        total_commits = conn.execute(
            f"SELECT COUNT(*) FROM read_parquet('{(cfg.storage.processed_dir / 'commits').as_posix()}/**/*.parquet', hive_partitioning=true)"
        ).fetchone()[0]
        total_fc = conn.execute(
            f"SELECT COUNT(*) FROM read_parquet('{(cfg.storage.processed_dir / 'file_changes').as_posix()}/**/*.parquet', hive_partitioning=true)"
        ).fetchone()[0]
        assert total_commits == 2
        assert total_fc == 3
    finally:
        conn.close()


def test_backfill_rebuilds_only_affected_partition(export_env):
    cfg, run_dir = export_env
    export_parquet(cfg, run_dir=run_dir)

    dec_file = cfg.storage.processed_dir / "file_changes" / "commit_month=2026-12" / "data.parquet"
    dec_mtime_before = dec_file.stat().st_mtime_ns

    # Load a historical November backfill commit into DuckDB
    repo = cfg.repositories[0]
    bf_since = datetime(2026, 11, 1, tzinfo=timezone.utc)
    bf_until = datetime(2026, 11, 15, tzinfo=timezone.utc)
    sha_old = "3" * 40
    bf_writer = RawRunWriter(
        cfg, bf_since, bf_until, now=datetime(2026, 12, 5, 18, 0, tzinfo=timezone.utc), mode="backfill"
    )
    bf_writer.start()
    client, _, _ = client_for(
        cfg,
        [
            make_response(body={"default_branch": "master", "language": "Python"}),
            make_response(body=[{"sha": sha_old}]),
            make_response(
                body={
                    "sha": sha_old,
                    "commit": {
                        "committer": {"name": "Alice", "email": "a@example.com", "date": "2026-11-10T11:00:00Z"},
                        "author": {"name": "Alice", "email": "a@example.com", "date": "2026-11-10T11:00:00Z"},
                        "message": "Historical backfill commit",
                    },
                    "parents": [{"sha": "0" * 40}],
                    "stats": {"additions": 5, "deletions": 0, "total": 5},
                    "files": [
                        {
                            "filename": "fastapi/backfill.py",
                            "status": "added",
                            "additions": 5,
                            "deletions": 0,
                            "changes": 5,
                            "patch": "@@ -0,0 +1,5 @@\n+code",
                        }
                    ],
                }
            ),
        ],
    )
    bf_res = extract_repository(client, cfg, repo, bf_since, bf_until, sink=bf_writer.sink)
    bf_writer.finalize([bf_res], expected_repositories=1)
    load_run(bf_writer.run_dir, cfg)

    # Rebuild ONLY commit_month=2026-11
    summary = export_parquet(cfg, run_dir=bf_writer.run_dir, months=["2026-11"])
    assert summary.months_exported == ("2026-11",)
    assert summary.passed is True

    # December partition was NOT rewritten; November partition now has 2 commits & 2 file changes
    assert dec_file.stat().st_mtime_ns == dec_mtime_before

    conn = duckdb.connect()
    try:
        nov_fc = conn.execute(
            f"SELECT COUNT(*) FROM read_parquet('{(cfg.storage.processed_dir / 'file_changes' / 'commit_month=2026-11' / 'data.parquet').as_posix()}')"
        ).fetchone()[0]
        all_commits = conn.execute(
            f"SELECT COUNT(*) FROM read_parquet('{(cfg.storage.processed_dir / 'commits').as_posix()}/**/*.parquet', hive_partitioning=true)"
        ).fetchone()[0]
        all_fc = conn.execute(
            f"SELECT COUNT(*) FROM read_parquet('{(cfg.storage.processed_dir / 'file_changes').as_posix()}/**/*.parquet', hive_partitioning=true)"
        ).fetchone()[0]
        assert nov_fc == 2
        assert all_commits == 3
        assert all_fc == 4
    finally:
        conn.close()


def test_failed_quality_gate_prevents_parquet_publication(export_env):
    cfg, run_dir = export_env
    # Corrupt staging data so pre-export validation fails
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute("UPDATE stg_file_changes SET additions = -99 WHERE filename = 'README.md'")
    conn.close()

    with pytest.raises(ExportError, match="quality gate FAILED"):
        export_parquet(cfg, run_dir=run_dir)

    # No Parquet files must be published
    assert not list(cfg.storage.processed_dir.rglob("*.parquet"))

    # CLI must also exit non-zero
    rc = export_main(
        [
            "--db",
            str(cfg.storage.warehouse_path),
            "--output-dir",
            str(cfg.storage.processed_dir),
            "--run-dir",
            str(run_dir),
        ]
    )
    assert rc == 1
    assert not list(cfg.storage.processed_dir.rglob("*.parquet"))


def test_forbidden_column_in_staging_blocks_export(export_env):
    cfg, _ = export_env
    conn = connect_db(cfg.storage.warehouse_path)
    conn.execute("ALTER TABLE stg_file_changes ADD COLUMN patch VARCHAR")
    conn.close()

    with pytest.raises(ExportError, match="quality gate FAILED"):
        export_parquet(cfg)

    assert not list(cfg.storage.processed_dir.rglob("*.parquet"))
