"""Shared test helpers: fake HTTP responses/sessions and pause-free config."""

import dataclasses
import json

import requests
from requests.structures import CaseInsensitiveDict

from src.config import load_config
from src.extract import GitHubClient

NOW = 1_000_000


def make_response(status=200, body=None, headers=None, url="https://api.github.com/x"):
    r = requests.Response()
    r.status_code = status
    r._content = json.dumps([] if body is None else body).encode()
    r.headers = CaseInsensitiveDict(headers or {})
    r.url = url
    return r


def link(url):
    return {"Link": f'<{url}>; rel="next"'}


class FakeSession:
    def __init__(self, responses):
        self.queue = list(responses)
        self.calls = []
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        item = self.queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def pause_free_cfg():
    c = load_config()
    return dataclasses.replace(
        c, github_api=dataclasses.replace(c.github_api, request_pause_seconds=0)
    )


def client_for(cfg, responses):
    sleeps = []
    session = FakeSession(responses)
    client = GitHubClient(cfg, "t", session=session, sleep=sleeps.append, clock=lambda: NOW)
    return client, session, sleeps
