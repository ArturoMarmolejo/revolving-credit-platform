import io
import json
import urllib.error

from extract import client as client_mod
from extract.client import ApiError, CreditApiClient
from extract.control import SqliteControl
from extract.run_extract import extract_resource
from extract.sinks import LocalSink


class FakeResp:
    def __init__(self, body):
        self.body = json.dumps(body).encode()

    def read(self):
        return self.body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def page(rows, has_next=False, cursor=None):
    return {"data": rows, "page_info": {"has_next": has_next, "end_cursor": cursor}, "api_version": "t"}


def test_retries_then_succeeds(monkeypatch):
    calls = {"n": 0}

    def fake(req, timeout=0):
        calls["n"] += 1
        if calls["n"] < 3:
            raise urllib.error.HTTPError(req.full_url, 503, "x", {}, io.BytesIO())
        return FakeResp(page([]))

    monkeypatch.setattr(client_mod.urllib.request, "urlopen", fake)
    c = CreditApiClient("http://x", "k", sleep=lambda s: None)
    assert list(c.pages("accounts"))[0][1]["data"] == []
    assert c.retries_used == 2


def test_gives_up_on_401(monkeypatch):
    def fake(req, timeout=0):
        raise urllib.error.HTTPError(req.full_url, 401, "x", {}, io.BytesIO())

    monkeypatch.setattr(client_mod.urllib.request, "urlopen", fake)
    c = CreditApiClient("http://x", "k", sleep=lambda s: None)
    try:
        list(c.pages("accounts"))
        assert False
    except ApiError:
        pass


def test_watermark_moves_only_on_success(monkeypatch, tmp_path):
    pages = iter([page([{"updated_at": "2026-01-01T00:00:00Z"}], True, "c1"),
                  page([{"updated_at": "2026-01-02T00:00:00Z"}])])
    monkeypatch.setattr(client_mod.urllib.request, "urlopen", lambda req, timeout=0: FakeResp(next(pages)))
    ctl, sink = SqliteControl(str(tmp_path / "c.db")), LocalSink(str(tmp_path / "b"))
    c = CreditApiClient("http://x", "k", sleep=lambda s: None)
    res = extract_resource(c, sink, ctl, "accounts", "run1")
    assert res["rows"] == 2
    assert ctl.get("credit-api", "accounts")[0] == "2026-01-02T00:00:00Z"


def test_failure_keeps_old_watermark(monkeypatch, tmp_path):
    def fake(req, timeout=0):
        raise urllib.error.HTTPError(req.full_url, 500, "x", {}, io.BytesIO())

    monkeypatch.setattr(client_mod.urllib.request, "urlopen", fake)
    ctl, sink = SqliteControl(str(tmp_path / "c.db")), LocalSink(str(tmp_path / "b"))
    c = CreditApiClient("http://x", "k", max_retries=1, sleep=lambda s: None)
    try:
        extract_resource(c, sink, ctl, "accounts", "run1")
    except ApiError:
        pass
    assert ctl.get("credit-api", "accounts")[0] == "1970-01-01T00:00:00Z"
