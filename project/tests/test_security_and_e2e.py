import dataclasses
import json
import os
import stat
import subprocess
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb

from dags import github_pipeline
from src.config import load_config
from src.extract import extract_repository
from src.load import connect_db, get_watermarks
from src.raw_storage import RawRunWriter, is_loadable
from src.security import (
    apply_raw_retention,
    main as security_main,
    restrict_raw_directory,
    run_security_audit,
)
from tests.helpers import client_for, make_response, pause_free_cfg


def _detail_payload(sha, ts, files, stats):
    return {
        "sha": sha,
        "commit": {
            "author": {
                "name": "Alice Security",
                "email": "alice@example.invalid",
                "date": ts,
            },
            "committer": {
                "name": "Alice Security",
                "email": "alice@example.invalid",
                "date": ts,
            },
            "message": "Sensitive message with internal note",
        },
        "author": {"login": "alice-sec"},
        "committer": {"login": "alice-sec"},
        "parents": [{"sha": "0" * 40}],
        "stats": stats,
        "files": files,
    }


def _stage_raw_run(cfg, repo, since, until, now, mode, responses):
    writer = RawRunWriter(cfg, since, until, now=now, mode=mode)
    writer.start()
    client, _, _ = client_for(cfg, responses)
    res = extract_repository(client, cfg, repo, since, until, sink=writer.sink)
    manifest = writer.finalize([res], expected_repositories=1)
    return writer.run_dir, manifest


def test_raw_retention_purges_expired_and_preserves_recent_and_running(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)
    (raw_dir / ".gitkeep").write_text("", encoding="utf-8")
    (raw_dir / "_exploration").mkdir()

    # 52 days old, completed -> MUST be deleted
    expired = raw_dir / "2026-10-15" / "run_001"
    expired.mkdir(parents=True)
    (expired / "manifest.json").write_text(json.dumps({"status": "success"}), encoding="utf-8")
    (expired / "payload.json").write_text('{"data": 12345}', encoding="utf-8")

    # 47 days old, still running -> MUST be skipped
    running = raw_dir / "2026-10-20" / "run_001"
    running.mkdir(parents=True)
    (running / "manifest.json").write_text(json.dumps({"status": "running"}), encoding="utf-8")

    # Exactly 30 days old -> MUST be retained (cutoff < 2026-11-06)
    boundary = raw_dir / "2026-11-06" / "run_001"
    boundary.mkdir(parents=True)
    (boundary / "manifest.json").write_text(json.dumps({"status": "success"}), encoding="utf-8")

    # Today -> MUST be retained
    recent = raw_dir / "2026-12-06" / "run_001"
    recent.mkdir(parents=True)
    (recent / "manifest.json").write_text(json.dumps({"status": "success"}), encoding="utf-8")

    ref = date(2026, 12, 6)
    dry = apply_raw_retention(raw_dir, retention_days=30, reference_date=ref, dry_run=True)
    assert dry.deleted_day_dirs == ("2026-10-15",)
    assert expired.exists()  # dry run preserves files

    applied = apply_raw_retention(raw_dir, retention_days=30, reference_date=ref, dry_run=False)
    assert applied.deleted_day_dirs == ("2026-10-15",)
    assert applied.bytes_freed > 0
    assert not (raw_dir / "2026-10-15").exists()
    assert (raw_dir / "2026-10-20").exists()
    assert (raw_dir / "2026-11-06").exists()
    assert (raw_dir / "2026-12-06").exists()
    assert (raw_dir / "_exploration").exists()
    assert (raw_dir / ".gitkeep").exists()


def test_restrict_raw_directory_permissions(tmp_path):
    raw_dir = tmp_path / "restricted_raw"
    res = restrict_raw_directory(raw_dir)
    assert res.passed is True
    assert raw_dir.exists()

    if os.name == "nt":
        acl = subprocess.run(
            ["icacls", str(raw_dir)], capture_output=True, text=True, check=True
        ).stdout
        assert "BUILTIN\\Users" not in acl
        assert "Everyone" not in acl
    else:
        if not str(raw_dir).startswith("/mnt/"):
            mode = stat.S_IMODE(raw_dir.stat().st_mode)
            assert (mode & 0o077) == 0


def test_repository_security_audit_passes_and_catches_forbidden_parquet(tmp_path):
    cfg = load_config()
    # Audit the real project configuration/git repo (against isolated empty processed/db)
    report = run_security_audit(
        cfg=cfg,
        db_path=tmp_path / "nonexistent.duckdb",
        raw_dir=tmp_path / "raw",
        processed_dir=tmp_path / "processed",
        enforce_permissions=True,
        apply_retention=False,
    )
    assert report.passed is True
    assert {c.name for c in report.checks} == {
        "raw_dir_permissions",
        "git_tracked_hygiene",
        "git_secret_scan",
        "license_compliance",
        "cleaned_parquet_privacy",
        "warehouse_privacy",
    }

    # Rogue Parquet with a 'patch' column must fail cleaned_parquet_privacy
    bad_dir = tmp_path / "bad_processed" / "file_changes" / "commit_month=2026-12"
    bad_dir.mkdir(parents=True)
    bad_pq = bad_dir / "data.parquet"
    c = duckdb.connect(":memory:")
    c.execute(
        f"COPY (SELECT 'fastapi/fastapi' AS repository, '@@ -1 +1 @@\n+SECRET' AS patch) "
        f"TO '{bad_pq.as_posix()}' (FORMAT PARQUET)"
    )
    c.close()

    bad_report = run_security_audit(
        cfg=cfg,
        db_path=tmp_path / "nonexistent.duckdb",
        raw_dir=tmp_path / "raw",
        processed_dir=tmp_path / "bad_processed",
    )
    assert bad_report.passed is False
    assert any(
        c.name == "cleaned_parquet_privacy" and not c.passed for c in bad_report.checks
    )

    rc = security_main(
        [
            "--db",
            str(tmp_path / "nonexistent.duckdb"),
            "--raw-dir",
            str(tmp_path / "raw"),
            "--processed-dir",
            str(tmp_path / "bad_processed"),
        ]
    )
    assert rc == 1


def test_end_to_end_lifecycle_and_failure_recovery_simulation(tmp_path):
    """Simulate all 6 Step 12 lifecycle & recovery scenarios end-to-end."""
    c = pause_free_cfg()
    raw_dir = tmp_path / "raw"
    processed_dir = tmp_path / "processed"
    db_path = tmp_path / "warehouse" / "e2e.duckdb"
    cfg = dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            raw_dir=raw_dir,
            processed_dir=processed_dir,
            warehouse_path=db_path,
        ),
    )
    repo = cfg.repositories[0]  # fastapi/fastapi

    sha1 = "a" * 40
    sha2 = "b" * 40
    sha_oct = "0" * 39 + "1"
    sha_bad = "f" * 40
    secret_patch = "@@ -1,2 +1,5 @@\n+API_KEY=sensitive_raw_only_token"

    # ------------------------------------------------------------------
    # 1. First execution (initial window)
    # ------------------------------------------------------------------
    since_1 = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    until_1 = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    run_1, _ = _stage_raw_run(
        cfg,
        repo,
        since_1,
        until_1,
        now=until_1,
        mode="initial",
        responses=[
            make_response(body={"default_branch": "master", "language": "Python"}),
            make_response(body=[{"sha": sha1}]),
            make_response(
                body=_detail_payload(
                    sha1,
                    "2026-12-03T10:00:00Z",
                    files=[
                        {
                            "filename": "fastapi/app.py",
                            "status": "modified",
                            "additions": 4,
                            "deletions": 1,
                            "changes": 5,
                            "patch": secret_patch,
                        }
                    ],
                    stats={"additions": 4, "deletions": 1, "total": 5},
                )
            ),
        ],
    )
    github_pipeline.run_pipeline_stages(
        {
            "skip_extract_run_dir": str(run_1),
            "db_path": str(db_path),
            "raw_dir": str(raw_dir),
            "processed_dir": str(processed_dir),
        }
    )

    # Raw JSON preserves patch text unchanged; cleaned Parquet/warehouse exclude it
    raw_detail = json.loads(
        (run_1 / repo.owner / repo.name / "commit_details" / f"{sha1}_p001.json").read_text(
            encoding="utf-8"
        )
    )
    assert raw_detail["files"][0]["patch"] == secret_patch
    assert get_watermarks(db_path)[repo.full_name] == until_1

    conn = connect_db(db_path, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM fact_file_change").fetchone()[0] == 1
    conn.close()

    # ------------------------------------------------------------------
    # 2. Repeated execution (same raw run -> idempotent, 0 duplicates)
    # ------------------------------------------------------------------
    github_pipeline.run_pipeline_stages(
        {
            "skip_extract_run_dir": str(run_1),
            "db_path": str(db_path),
            "raw_dir": str(raw_dir),
            "processed_dir": str(processed_dir),
        }
    )
    conn = connect_db(db_path, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM stg_commits").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM fact_file_change").fetchone()[0] == 1
    conn.close()

    # ------------------------------------------------------------------
    # 3. Backfill (historical October window -> watermarks unchanged)
    # ------------------------------------------------------------------
    bf_since = datetime(2026, 10, 1, tzinfo=timezone.utc)
    bf_until = datetime(2026, 10, 15, tzinfo=timezone.utc)
    run_bf, _ = _stage_raw_run(
        cfg,
        repo,
        bf_since,
        bf_until,
        now=datetime(2026, 12, 5, 13, 0, tzinfo=timezone.utc),
        mode="backfill",
        responses=[
            make_response(body={"default_branch": "master", "language": "Python"}),
            make_response(body=[{"sha": sha_oct}]),
            make_response(
                body=_detail_payload(
                    sha_oct,
                    "2026-10-10T09:00:00Z",
                    files=[
                        {
                            "filename": "README.md",
                            "status": "modified",
                            "additions": 2,
                            "deletions": 0,
                            "changes": 2,
                            "patch": "@@ -1 +1,2 @@\n+doc",
                        }
                    ],
                    stats={"additions": 2, "deletions": 0, "total": 2},
                )
            ),
        ],
    )
    github_pipeline.run_pipeline_stages(
        {
            "skip_extract_run_dir": str(run_bf),
            "db_path": str(db_path),
            "raw_dir": str(raw_dir),
            "processed_dir": str(processed_dir),
        }
    )
    assert get_watermarks(db_path)[repo.full_name] == until_1
    assert (processed_dir / "file_changes" / "commit_month=2026-10" / "data.parquet").exists()
    conn = connect_db(db_path, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM fact_file_change").fetchone()[0] == 2
    conn.close()

    # ------------------------------------------------------------------
    # 4. API failure (HTTP 404 on detail -> failed manifest excluded from load)
    # ------------------------------------------------------------------
    since_2 = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    until_2 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    run_api_fail, manifest_fail = _stage_raw_run(
        cfg,
        repo,
        since_2,
        until_2,
        now=until_2,
        mode="incremental",
        responses=[
            make_response(body={"default_branch": "master", "language": "Python"}),
            make_response(body=[{"sha": sha2}]),
            make_response(404, {"message": "Not Found"}),
        ],
    )
    assert manifest_fail["status"] == "failed"
    assert is_loadable(run_api_fail) is False
    try:
        github_pipeline.run_pipeline_stages(
            {
                "skip_extract_run_dir": str(run_api_fail),
                "db_path": str(db_path),
                "raw_dir": str(raw_dir),
                "processed_dir": str(processed_dir),
            }
        )
        assert False, "Expected RuntimeError for non-loadable raw run"
    except RuntimeError:
        pass
    assert get_watermarks(db_path)[repo.full_name] == until_1

    # ------------------------------------------------------------------
    # 5. Quality-check failure (corrupt additions=-10 -> rolled back, HWM kept)
    # ------------------------------------------------------------------
    run_bad_qc, _ = _stage_raw_run(
        cfg,
        repo,
        since_2,
        until_2,
        now=datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc),
        mode="incremental",
        responses=[
            make_response(body={"default_branch": "master", "language": "Python"}),
            make_response(body=[{"sha": sha_bad}]),
            make_response(
                body=_detail_payload(
                    sha_bad,
                    "2026-12-06T09:00:00Z",
                    files=[
                        {
                            "filename": "fastapi/corrupt.py",
                            "status": "added",
                            "additions": -10,
                            "deletions": 0,
                            "changes": 10,
                        }
                    ],
                    stats={"additions": 10, "deletions": 0, "total": 10},
                )
            ),
        ],
    )
    try:
        github_pipeline.run_pipeline_stages(
            {
                "skip_extract_run_dir": str(run_bad_qc),
                "db_path": str(db_path),
                "raw_dir": str(raw_dir),
                "processed_dir": str(processed_dir),
            }
        )
        assert False, "Expected RuntimeError on quality-check failure"
    except RuntimeError:
        pass
    assert get_watermarks(db_path)[repo.full_name] == until_1
    conn = connect_db(db_path, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM stg_commits").fetchone()[0] == 2
    assert conn.execute("SELECT COUNT(*) FROM fact_file_change").fetchone()[0] == 2
    conn.close()

    # ------------------------------------------------------------------
    # 6. Pipeline recovery + 30-day retention enforcement
    # ------------------------------------------------------------------
    expired_day = raw_dir / "2026-09-01" / "run_001"
    expired_day.mkdir(parents=True)
    (expired_day / "manifest.json").write_text(json.dumps({"status": "success"}), encoding="utf-8")

    run_recover, _ = _stage_raw_run(
        cfg,
        repo,
        since_2,
        until_2,
        now=datetime(2026, 12, 6, 12, 5, tzinfo=timezone.utc),
        mode="incremental",
        responses=[
            make_response(body={"default_branch": "master", "language": "Python"}),
            make_response(body=[{"sha": sha2}]),
            make_response(
                body=_detail_payload(
                    sha2,
                    "2026-12-06T09:00:00Z",
                    files=[
                        {
                            "filename": "fastapi/recovered.py",
                            "status": "added",
                            "additions": 10,
                            "deletions": 0,
                            "changes": 10,
                            "patch": "@@ -0,0 +1,10 @@\n+ok",
                        }
                    ],
                    stats={"additions": 10, "deletions": 0, "total": 10},
                )
            ),
        ],
    )
    github_pipeline.run_pipeline_stages(
        {
            "skip_extract_run_dir": str(run_recover),
            "db_path": str(db_path),
            "raw_dir": str(raw_dir),
            "processed_dir": str(processed_dir),
        }
    )

    assert get_watermarks(db_path)[repo.full_name] == until_2
    assert not (raw_dir / "2026-09-01").exists()  # purged by task 8 retention
    assert (raw_dir / "2026-12-06").exists()
    conn = connect_db(db_path, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM stg_commits").fetchone()[0] == 3
    assert conn.execute("SELECT COUNT(*) FROM fact_file_change").fetchone()[0] == 3
    conn.close()

    # Final security audit on recovered artifacts passes cleanly
    audit = run_security_audit(
        cfg=cfg,
        db_path=db_path,
        raw_dir=raw_dir,
        processed_dir=processed_dir,
        enforce_permissions=True,
        apply_retention=False,
    )
    assert audit.passed is True
