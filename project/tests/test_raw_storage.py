import dataclasses
import hashlib
import json
from datetime import date, datetime, timezone

import pytest

from src.extract import extract_repository
from src.raw_storage import (
    RawRunWriter,
    create_run_dir,
    is_loadable,
    load_manifest,
    write_atomic,
)
from tests.helpers import client_for, link, make_response, pause_free_cfg

SINCE = datetime(2026, 12, 1, tzinfo=timezone.utc)
UNTIL = datetime(2026, 12, 5, tzinfo=timezone.utc)


@pytest.fixture
def cfg(tmp_path):
    c = pause_free_cfg()
    return dataclasses.replace(
        c, storage=dataclasses.replace(c.storage, raw_dir=tmp_path / "raw")
    )


def good_responses():
    return [
        make_response(body={"default_branch": "main"}),
        make_response(body=[{"sha": "aaa"}, {"sha": "bbb"}], headers=link("https://a/l2")),
        make_response(body=[{"sha": "bbb"}]),
        make_response(body={"files": [1]}, headers=link("https://a/d2")),
        make_response(body={"files": [2]}),
        make_response(body={"files": []}),
    ]


def run(cfg, responses):
    repo = cfg.repositories[0]
    client, _, _ = client_for(cfg, responses)
    writer = RawRunWriter(cfg, SINCE, UNTIL)
    writer.start()
    res = extract_repository(client, cfg, repo, SINCE, UNTIL, sink=writer.sink)
    return writer, res


def test_run_dirs_are_numbered(tmp_path):
    d = date(2026, 12, 5)
    assert create_run_dir(tmp_path, d).name == "run_001"
    assert create_run_dir(tmp_path, d).name == "run_002"


def test_write_atomic_leaves_no_tmp(tmp_path):
    target = tmp_path / "a" / "b.json"
    write_atomic(target, b'{"x": 1}')
    assert target.read_bytes() == b'{"x": 1}'
    assert not list(tmp_path.rglob("*.tmp"))


def test_successful_run_writes_unchanged_files_and_manifest(cfg):
    responses = good_responses()
    bodies = [r._content for r in responses]
    writer, res = run(cfg, responses)
    manifest = writer.finalize([res], expected_repositories=1)
    base = writer.run_dir / cfg.repositories[0].owner / cfg.repositories[0].name

    assert (base / "repo.json").read_bytes() == bodies[0]
    assert (base / "commits" / "page_0001.json").read_bytes() == bodies[1]
    assert (base / "commits" / "page_0002.json").read_bytes() == bodies[2]
    assert (base / "commit_details" / "aaa_p001.json").read_bytes() == bodies[3]
    assert (base / "commit_details" / "aaa_p002.json").read_bytes() == bodies[4]
    assert (base / "commit_details" / "bbb_p001.json").read_bytes() == bodies[5]

    assert manifest["status"] == "success"
    entry = manifest["repositories"][0]
    assert entry["reconciliation"]["passed"] is True
    assert entry["reconciliation"]["stored_repo_metadata_present"] is True
    assert entry["stored"]["total_files"] == 6
    assert entry["commits_discovered"] == 2 and entry["duplicate_shas"] == 1
    assert manifest["totals"]["repo_metadata_files"] == 1
    assert manifest["totals"]["stored_files"] == 6
    assert manifest["totals"]["stored_files_by_kind"] == {
        "repo": 1,
        "commits": 2,
        "commit_detail": 3,
    }
    assert sum(manifest["totals"]["stored_files_by_kind"].values()) == manifest["totals"]["stored_files"]
    for f in manifest["files"]:
        data = (writer.run_dir / f["path"]).read_bytes()
        assert hashlib.sha256(data).hexdigest() == f["sha256"]
        assert len(data) == f["bytes"]
    assert is_loadable(writer.run_dir)
    assert load_manifest(writer.run_dir)["run_id"] == writer.run_id
    assert not list(writer.run_dir.rglob("*.tmp"))


def test_manifest_running_before_finalize(cfg):
    writer = RawRunWriter(cfg, SINCE, UNTIL)
    writer.start()
    assert load_manifest(writer.run_dir)["status"] == "running"
    assert not is_loadable(writer.run_dir)


def test_failed_detail_marks_run_failed(cfg):
    responses = good_responses()[:3] + [make_response(404, {"message": "Not Found"})]
    writer, res = run(cfg, responses)
    manifest = writer.finalize([res], expected_repositories=1)
    assert res.status == "failed"
    assert manifest["status"] == "failed"
    assert not is_loadable(writer.run_dir)


def test_missing_repository_marks_run_failed(cfg):
    writer, res = run(cfg, good_responses())
    manifest = writer.finalize([res], expected_repositories=2)
    assert manifest["repositories"][0]["status"] == "success"
    assert manifest["status"] == "failed"
    assert not is_loadable(writer.run_dir)
