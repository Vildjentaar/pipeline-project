from datetime import datetime, timezone

import pytest
import requests

from src.extract import (
    ExtractionError,
    extract_repository,
    resolve_window,
)
from tests.helpers import (
    NOW,
    client_for,
    link,
    make_response,
    pause_free_cfg,
)


@pytest.fixture
def cfg():
    return pause_free_cfg()


def test_pagination_follows_next_links(cfg):
    client, session, _ = client_for(cfg, [
        make_response(body=[1], headers=link("https://a/p2")),
        make_response(body=[2], headers=link("https://a/p3")),
        make_response(body=[3]),
    ])
    pages = list(client.paginate("https://a/p1", {"per_page": 100}))
    assert [p.json() for p in pages] == [[1], [2], [3]]
    assert session.calls == [
        ("https://a/p1", {"per_page": 100}),
        ("https://a/p2", None),
        ("https://a/p3", None),
    ]


def test_retry_on_5xx_then_success(cfg):
    client, _, sleeps = client_for(cfg, [make_response(502), make_response(200, [1])])
    resp = client.get("https://a/x")
    assert resp.attempts == 2
    assert sleeps == [2.0]


def test_retry_after_respected_on_429(cfg):
    client, _, sleeps = client_for(
        cfg, [make_response(429, headers={"Retry-After": "7"}), make_response(200)]
    )
    client.get("https://a/x")
    assert sleeps == [7.0]


def test_primary_rate_limit_403_waits_for_reset(cfg):
    headers = {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": str(NOW + 30)}
    client, _, sleeps = client_for(cfg, [make_response(403, headers=headers), make_response(200)])
    client.get("https://a/x")
    assert sleeps == [31.0]


def test_secondary_rate_limit_403_message(cfg):
    body = {"message": "You have exceeded a secondary rate limit"}
    client, _, sleeps = client_for(cfg, [make_response(403, body), make_response(200)])
    client.get("https://a/x")
    assert sleeps == [cfg.github_api.max_backoff_seconds]


def test_non_retryable_404_fails_fast(cfg):
    client, session, _ = client_for(cfg, [make_response(404, {"message": "Not Found"})])
    with pytest.raises(ExtractionError):
        client.get("https://a/x")
    assert len(session.calls) == 1


def test_retries_exhausted_raises(cfg):
    n = cfg.github_api.max_retries + 1
    client, session, _ = client_for(cfg, [make_response(503) for _ in range(n)])
    with pytest.raises(ExtractionError):
        client.get("https://a/x")
    assert len(session.calls) == n


def test_timeout_is_retried(cfg):
    client, _, sleeps = client_for(cfg, [requests.Timeout(), make_response(200)])
    assert client.get("https://a/x").attempts == 2
    assert sleeps == [2.0]


def test_rate_limit_wait_too_long_aborts(cfg):
    headers = {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": str(NOW + 5000)}
    client, _, _ = client_for(cfg, [make_response(403, headers=headers)])
    with pytest.raises(ExtractionError, match="exceeds limit"):
        client.get("https://a/x")


def test_extract_repository_reconciles_with_detail_pagination(cfg):
    repo = cfg.repositories[0]
    base = f"{cfg.github_api.base_url}/repos/{repo.owner}/{repo.name}"
    client, _, _ = client_for(cfg, [
        make_response(body={"default_branch": "main"}),
        make_response(body=[{"sha": "aaa"}, {"sha": "bbb"}], headers=link("https://a/l2")),
        make_response(body=[{"sha": "bbb"}]),  # duplicate across pages
        make_response(body={"files": [1]}, headers=link("https://a/d2")),
        make_response(body={"files": [2]}),
        make_response(body={"files": []}),
    ])
    # the raw bodies are plain dicts/lists; the repo-info response is a dict
    calls = []
    since = datetime(2026, 12, 1, tzinfo=timezone.utc)
    until = datetime(2026, 12, 5, tzinfo=timezone.utc)
    res = extract_repository(
        client, cfg, repo, since, until,
        sink=lambda kind, r, key, idx, resp: calls.append((kind, key, idx)),
    )
    assert base
    assert res.status == "success"
    assert res.commits_discovered == 2
    assert res.duplicate_shas == 1
    assert res.list_pages == 2
    assert res.detail_pages == 3
    assert res.details_retrieved == 2
    assert len(calls) == 1 + 2 + 3


def test_resolve_window_defaults_and_validation(cfg):
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    since, until = resolve_window(cfg, None, None, now)
    assert until == now
    assert (until - since).days == cfg.extraction.initial_window_days
    since, _ = resolve_window(cfg, "2026-11-01", None, now)
    assert since == datetime(2026, 11, 1, tzinfo=timezone.utc)
    with pytest.raises(ValueError):
        resolve_window(cfg, "2026-12-06", None, now)
