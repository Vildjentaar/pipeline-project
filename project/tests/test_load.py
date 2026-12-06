import dataclasses
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pytest

from src.extract import extract_repository, iso_z, resolve_repo_window
from src.load import (
    LoadError,
    connect_db,
    extract_file_extension,
    get_watermarks,
    load_run,
    purge_run_records,
)
from src.raw_storage import RawRunWriter
from tests.helpers import client_for, link, make_response, pause_free_cfg


@pytest.fixture
def cfg(tmp_path):
    c = pause_free_cfg()
    return dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            raw_dir=tmp_path / "raw",
            warehouse_path=tmp_path / "warehouse" / "test.duckdb",
        ),
    )


def _commit_detail_body(sha, ts, files, stats=None, parents=None):
    return {
        "sha": sha,
        "commit": {
            "author": {
                "name": "Alice Example",
                "email": "alice@example.com",
                "date": ts,
            },
            "committer": {
                "name": "Alice Example",
                "email": "alice@example.com",
                "date": ts,
            },
            "message": "Sensitive commit message that must not enter staging",
        },
        "author": {"login": "alice"},
        "committer": {"login": "alice"},
        "parents": parents if parents is not None else [{"sha": "0" * 40}],
        "stats": stats or {"additions": 10, "deletions": 2, "total": 12},
        "files": files,
    }


def _create_raw_run(cfg, repo_scripts, since, until, now=None, mode="initial"):
    """Helper to produce a real on-disk raw run via RawRunWriter + FakeSession."""
    writer = RawRunWriter(cfg, since, until, now=now or until, mode=mode)
    writer.start()
    results = []
    for repo, responses in repo_scripts:
        client, _, _ = client_for(cfg, responses)
        res = extract_repository(client, cfg, repo, since, until, sink=writer.sink)
        results.append(res)
    writer.finalize(results, expected_repositories=len(repo_scripts))
    return writer.run_dir


def _sample_initial_run(cfg):
    repo_a = cfg.repositories[0]  # fastapi/fastapi
    repo_b = cfg.repositories[1]  # encode/httpx (0 commits)
    since = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    until = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)

    sha1 = "a" * 40
    sha2 = "b" * 40
    ts1 = "2026-12-03T10:00:00Z"
    ts2 = "2026-12-05T09:30:00Z"

    scripts = [
        (
            repo_a,
            [
                make_response(body={"default_branch": "master", "language": "Python"}),
                make_response(body=[{"sha": sha1}, {"sha": sha2}]),
                # sha1 has 2 detail pages
                make_response(
                    body=_commit_detail_body(
                        sha1,
                        ts1,
                        files=[
                            {
                                "filename": "fastapi/routing.py",
                                "status": "modified",
                                "additions": 7,
                                "deletions": 2,
                                "changes": 9,
                                "patch": "@@ -1,2 +1,7 @@\n+SECRET_TOKEN=xyz",
                            }
                        ],
                        stats={"additions": 10, "deletions": 2, "total": 12},
                    ),
                    headers=link("https://api.github.com/detail_p2"),
                ),
                make_response(
                    body=_commit_detail_body(
                        sha1,
                        ts1,
                        files=[
                            {
                                "filename": "docs/img/logo.png",
                                "status": "added",
                                "additions": 3,
                                "deletions": 0,
                                "changes": 3,
                            }
                        ],
                    )
                ),
                # sha2 has 1 detail page, extensionless file
                make_response(
                    body=_commit_detail_body(
                        sha2,
                        ts2,
                        files=[
                            {
                                "filename": "Dockerfile",
                                "status": "modified",
                                "additions": 1,
                                "deletions": 1,
                                "changes": 2,
                                "patch": "@@ -1 +1 @@\n-a\n+b",
                            }
                        ],
                        stats={"additions": 1, "deletions": 1, "total": 2},
                    )
                ),
            ],
        ),
        (
            repo_b,
            [
                make_response(body={"default_branch": "master", "language": "Python"}),
                make_response(body=[]),
            ],
        ),
    ]
    return _create_raw_run(cfg, scripts, since, until, mode="initial"), since, until


def test_extract_file_extension():
    assert extract_file_extension("fastapi/routing.py") == "py"
    assert extract_file_extension("README.MD") == "md"
    assert extract_file_extension("Dockerfile") == "none"
    assert extract_file_extension(".gitignore") == "none"
    assert extract_file_extension("archive.tar.gz") == "gz"


def test_initial_load_populates_staging_and_watermarks(cfg):
    run_dir, _, until = _sample_initial_run(cfg)
    summary = load_run(run_dir, cfg)

    assert summary.total_stg_commits == 2
    assert summary.total_stg_file_changes == 3
    assert summary.state_committed is True

    conn = duckdb.connect(str(cfg.storage.warehouse_path), read_only=True)
    try:
        # Confirm no patch text, commit messages, or contributor identity columns exist
        for table in ("stg_commits", "stg_file_changes"):
            cols = {
                row[0]
                for row in conn.execute(f"DESCRIBE {table}").fetchall()
            }
            forbidden = {"patch", "message", "author", "committer", "email", "login", "author_name"}
            assert cols.isdisjoint(forbidden)

        # Verify patch_available accuracy
        rows = conn.execute(
            "SELECT filename, file_extension, patch_available "
            "FROM stg_file_changes ORDER BY filename"
        ).fetchall()
        assert rows == [
            ("Dockerfile", "none", True),
            ("docs/img/logo.png", "png", False),
            ("fastapi/routing.py", "py", True),
        ]
    finally:
        conn.close()

    # Watermarks advance to contiguous window_until; last_commit_timestamp records latest commit
    watermarks = get_watermarks(cfg.storage.warehouse_path)
    assert watermarks["fastapi/fastapi"] == until
    assert watermarks["encode/httpx"] == until

    conn = connect_db(cfg.storage.warehouse_path, read_only=True)
    try:
        commit_ts_map = dict(
            conn.execute(
                "SELECT repository, last_commit_timestamp FROM pipeline_state"
            ).fetchall()
        )
        assert commit_ts_map["fastapi/fastapi"] == datetime(2026, 12, 5, 9, 30, tzinfo=timezone.utc)
        assert commit_ts_map["encode/httpx"] is None
    finally:
        conn.close()


def test_idempotency_reprocessing_creates_no_duplicates(cfg):
    run_dir, _, _ = _sample_initial_run(cfg)
    first = load_run(run_dir, cfg)
    hwm_first = get_watermarks(cfg.storage.warehouse_path)

    second = load_run(run_dir, cfg)
    hwm_second = get_watermarks(cfg.storage.warehouse_path)

    assert first.total_stg_commits == second.total_stg_commits == 2
    assert first.total_stg_file_changes == second.total_stg_file_changes == 3
    assert all(r.commits_inserted == 0 for r in second.repositories)
    assert all(r.files_inserted == 0 for r in second.repositories)
    assert hwm_first == hwm_second


def test_incremental_overlap_load_inserts_only_new_and_advances_watermark(cfg):
    run_dir_1, _, _ = _sample_initial_run(cfg)
    load_run(run_dir_1, cfg)

    watermarks = get_watermarks(cfg.storage.warehouse_path)
    now_day2 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    repo_a = cfg.repositories[0]

    # Verify incremental window uses high_water_mark - overlap_hours
    since_2, until_2, mode_2 = resolve_repo_window(
        cfg, None, None, now_day2, watermark=watermarks[repo_a.full_name]
    )
    assert mode_2 == "incremental"
    assert since_2 == watermarks[repo_a.full_name] - timedelta(
        hours=cfg.extraction.overlap_hours
    )
    assert until_2 == now_day2

    # Second run overlaps sha2 (already loaded) and introduces sha3 (new)
    sha2 = "b" * 40
    sha3 = "c" * 40
    ts2 = "2026-12-05T09:30:00Z"
    ts3 = "2026-12-06T08:15:00Z"

    run_dir_2 = _create_raw_run(
        cfg,
        [
            (
                repo_a,
                [
                    make_response(body={"default_branch": "master", "language": "Python"}),
                    make_response(body=[{"sha": sha2}, {"sha": sha3}]),
                    make_response(
                        body=_commit_detail_body(
                            sha2,
                            ts2,
                            files=[
                                {
                                    "filename": "Dockerfile",
                                    "status": "modified",
                                    "additions": 1,
                                    "deletions": 1,
                                    "changes": 2,
                                    "patch": "@@ -1 +1 @@\n-a\n+b",
                                }
                            ],
                            stats={"additions": 1, "deletions": 1, "total": 2},
                        )
                    ),
                    make_response(
                        body=_commit_detail_body(
                            sha3,
                            ts3,
                            files=[
                                {
                                    "filename": "fastapi/security.py",
                                    "status": "added",
                                    "additions": 20,
                                    "deletions": 0,
                                    "changes": 20,
                                    "patch": "@@ -0,0 +1,20 @@\n+code",
                                }
                            ],
                            stats={"additions": 20, "deletions": 0, "total": 20},
                        )
                    ),
                ],
            )
        ],
        since_2,
        until_2,
        mode="incremental",
    )

    summary_2 = load_run(run_dir_2, cfg)
    r = summary_2.repositories[0]
    assert r.commits_in_run == 2
    assert r.commits_inserted == 1
    assert r.commits_updated == 1
    assert r.files_inserted == 1
    assert summary_2.total_stg_commits == 3
    assert summary_2.total_stg_file_changes == 4

    new_wm = get_watermarks(cfg.storage.warehouse_path)
    assert new_wm[repo_a.full_name] == until_2


def test_backfill_loads_historical_without_corrupting_state(cfg):
    run_dir_1, _, _ = _sample_initial_run(cfg)
    load_run(run_dir_1, cfg)
    hwm_before = get_watermarks(cfg.storage.warehouse_path)

    repo_a = cfg.repositories[0]
    bf_since, bf_until, bf_mode = resolve_repo_window(
        cfg,
        "2026-11-01",
        "2026-11-15",
        datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc),
        watermark=hwm_before[repo_a.full_name],
    )
    assert bf_mode == "backfill"

    old_sha = "1" * 40
    old_ts = "2026-11-10T14:00:00Z"
    bf_run_dir = _create_raw_run(
        cfg,
        [
            (
                repo_a,
                [
                    make_response(body={"default_branch": "master", "language": "Python"}),
                    make_response(body=[{"sha": old_sha}]),
                    make_response(
                        body=_commit_detail_body(
                            old_sha,
                            old_ts,
                            files=[
                                {
                                    "filename": "fastapi/old.py",
                                    "status": "modified",
                                    "additions": 4,
                                    "deletions": 1,
                                    "changes": 5,
                                    "patch": "@@ -1 +1 @@\n-old\n+new",
                                }
                            ],
                            stats={"additions": 4, "deletions": 1, "total": 5},
                        )
                    ),
                ],
            )
        ],
        bf_since,
        bf_until,
        now=datetime(2026, 12, 5, 13, 0, tzinfo=timezone.utc),
        mode="backfill",
    )

    bf_summary = load_run(bf_run_dir, cfg)
    assert bf_summary.mode == "backfill"
    assert bf_summary.state_committed is False
    assert bf_summary.total_stg_commits == 3
    assert bf_summary.total_stg_file_changes == 4

    # High-water marks must be completely unaffected by backfill
    hwm_after = get_watermarks(cfg.storage.warehouse_path)
    assert hwm_after == hwm_before

    # Even if loaded with backfill=False, monotonic protection must NOT regress HWM
    load_run(bf_run_dir, cfg, backfill=False)
    assert get_watermarks(cfg.storage.warehouse_path) == hwm_before


def test_failed_or_running_raw_run_is_rejected(cfg):
    since = datetime(2026, 12, 1, tzinfo=timezone.utc)
    until = datetime(2026, 12, 5, tzinfo=timezone.utc)
    writer = RawRunWriter(cfg, since, until)
    writer.start()  # status == "running"

    with pytest.raises(LoadError, match="not loadable"):
        load_run(writer.run_dir, cfg)

    writer.finalize([], expected_repositories=1)  # status == "failed"
    with pytest.raises(LoadError, match="not loadable"):
        load_run(writer.run_dir, cfg)


def test_no_commit_state_defers_watermark_advancement(cfg):
    run_dir, _, _ = _sample_initial_run(cfg)
    summary = load_run(run_dir, cfg, commit_state=False)
    assert summary.total_stg_commits == 2
    assert summary.state_committed is False
    assert get_watermarks(cfg.storage.warehouse_path) == {}


def test_quiet_repo_with_only_overlap_commits_advances_to_window_until(cfg):
    run_dir_1, _, until_1 = _sample_initial_run(cfg)
    load_run(run_dir_1, cfg)
    repo_a = cfg.repositories[0]

    # Day 2 run sees only sha2 (from 24h overlap), no new commits
    since_2 = until_1 - timedelta(hours=cfg.extraction.overlap_hours)
    until_2 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    sha2 = "b" * 40
    ts2 = "2026-12-05T09:30:00Z"
    run_dir_2 = _create_raw_run(
        cfg,
        [
            (
                repo_a,
                [
                    make_response(body={"default_branch": "master", "language": "Python"}),
                    make_response(body=[{"sha": sha2}]),
                    make_response(
                        body=_commit_detail_body(
                            sha2,
                            ts2,
                            files=[
                                {
                                    "filename": "Dockerfile",
                                    "status": "modified",
                                    "additions": 1,
                                    "deletions": 1,
                                    "changes": 2,
                                    "patch": "@@ -1 +1 @@\n-a\n+b",
                                }
                            ],
                            stats={"additions": 1, "deletions": 1, "total": 2},
                        )
                    ),
                ],
            )
        ],
        since_2,
        until_2,
        mode="incremental",
    )

    load_run(run_dir_2, cfg)
    assert get_watermarks(cfg.storage.warehouse_path)[repo_a.full_name] == until_2


def test_advance_watermarks_rejects_unprocessed_gap(cfg):
    run_dir_1, _, until_1 = _sample_initial_run(cfg)
    load_run(run_dir_1, cfg)
    hwm_before = get_watermarks(cfg.storage.warehouse_path)

    # Non-backfill run starting strictly AFTER existing HWM skips an interval -> must fail
    repo_a = cfg.repositories[0]
    gap_since = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
    gap_until = datetime(2026, 12, 8, 0, 0, tzinfo=timezone.utc)
    gap_run = _create_raw_run(
        cfg,
        [
            (
                repo_a,
                [
                    make_response(body={"default_branch": "master", "language": "Python"}),
                    make_response(body=[]),
                ],
            )
        ],
        gap_since,
        gap_until,
        mode="incremental",
    )
    with pytest.raises(LoadError, match="unprocessed gap"):
        load_run(gap_run, cfg)
    assert get_watermarks(cfg.storage.warehouse_path) == hwm_before


def test_transactional_load_validate_rolls_back_invalid_rows_and_recovers(cfg):
    run_dir_1, _, until_1 = _sample_initial_run(cfg)
    load_run(run_dir_1, cfg, validate=True)
    repo_a = cfg.repositories[0]

    # Run 2 introduces a brand-new commit SHA with invalid additions=-5
    since_2 = until_1 - timedelta(hours=cfg.extraction.overlap_hours)
    until_2 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    bad_sha = "f" * 40
    corrupt_run = _create_raw_run(
        cfg,
        [
            (
                repo_a,
                [
                    make_response(body={"default_branch": "master", "language": "Python"}),
                    make_response(body=[{"sha": bad_sha}]),
                    make_response(
                        body=_commit_detail_body(
                            bad_sha,
                            "2026-12-06T08:00:00Z",
                            files=[
                                {
                                    "filename": "fastapi/broken.py",
                                    "status": "added",
                                    "additions": -5,
                                    "deletions": 0,
                                    "changes": 5,
                                    "patch": "@@ -0,0 +1 @@\n+x",
                                }
                            ],
                            stats={"additions": 5, "deletions": 0, "total": 5},
                        )
                    ),
                ],
            )
        ],
        since_2,
        until_2,
        mode="incremental",
    )

    with pytest.raises(LoadError, match="rolling back"):
        load_run(corrupt_run, cfg, commit_state=False, validate=True)

    # Confirm zero dirty rows persisted and watermark did not advance
    conn = connect_db(cfg.storage.warehouse_path, read_only=True)
    try:
        assert conn.execute("SELECT COUNT(*) FROM stg_commits").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM stg_commits WHERE commit_sha = ?", [bad_sha]).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM stg_file_changes WHERE commit_sha = ?", [bad_sha]).fetchone()[0] == 0
    finally:
        conn.close()
    assert get_watermarks(cfg.storage.warehouse_path)[repo_a.full_name] == until_1

    # Explicit purge helper also cleans a manually loaded unvalidated run
    load_run(corrupt_run, cfg, commit_state=False, validate=False)
    purged_c, purged_f = purge_run_records(cfg.storage.warehouse_path, f"{until_2.date().isoformat()}/run_001")
    assert (purged_c, purged_f) == (1, 1)

    # Subsequent valid run recovers cleanly without manual DB surgery
    valid_run = _create_raw_run(
        cfg,
        [
            (
                repo_a,
                [
                    make_response(body={"default_branch": "master", "language": "Python"}),
                    make_response(body=[{"sha": bad_sha}]),
                    make_response(
                        body=_commit_detail_body(
                            bad_sha,
                            "2026-12-06T08:00:00Z",
                            files=[
                                {
                                    "filename": "fastapi/fixed.py",
                                    "status": "added",
                                    "additions": 5,
                                    "deletions": 0,
                                    "changes": 5,
                                    "patch": "@@ -0,0 +1 @@\n+x",
                                }
                            ],
                            stats={"additions": 5, "deletions": 0, "total": 5},
                        )
                    ),
                ],
            )
        ],
        since_2,
        until_2,
        now=datetime(2026, 12, 6, 12, 5, tzinfo=timezone.utc),
        mode="incremental",
    )
    summary = load_run(valid_run, cfg, validate=True)
    assert summary.total_stg_commits == 3
    assert get_watermarks(cfg.storage.warehouse_path)[repo_a.full_name] == until_2


def test_clock_skewed_commit_does_not_push_watermark_past_window_until(cfg):
    repo_a = cfg.repositories[0]
    since = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    until = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    skewed_sha = "e" * 40
    skewed_ts = datetime(2026, 12, 5, 14, 0, tzinfo=timezone.utc)

    run_dir = _create_raw_run(
        cfg,
        [
            (
                repo_a,
                [
                    make_response(body={"default_branch": "master", "language": "Python"}),
                    make_response(body=[{"sha": skewed_sha}]),
                    make_response(
                        body=_commit_detail_body(
                            skewed_sha,
                            iso_z(skewed_ts),
                            files=[
                                {
                                    "filename": "fastapi/skew.py",
                                    "status": "added",
                                    "additions": 2,
                                    "deletions": 0,
                                    "changes": 2,
                                    "patch": "@@ -0,0 +1,2 @@\n+x",
                                }
                            ],
                            stats={"additions": 2, "deletions": 0, "total": 2},
                        )
                    ),
                ],
            )
        ],
        since,
        until,
        mode="incremental",
    )

    load_run(run_dir, cfg, validate=True)
    assert get_watermarks(cfg.storage.warehouse_path)[repo_a.full_name] == until

    conn = connect_db(cfg.storage.warehouse_path, read_only=True)
    try:
        lct = conn.execute(
            "SELECT last_commit_timestamp FROM pipeline_state WHERE repository = ?",
            [repo_a.full_name],
        ).fetchone()[0]
        assert lct == skewed_ts
    finally:
        conn.close()
