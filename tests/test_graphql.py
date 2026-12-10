"""GraphQL endpoint of the mock API and the GraphQL extractor client, tested against a tiny SQLite file."""
import importlib.util
import pathlib
import sqlite3
import sys

import pytest
from fastapi.testclient import TestClient

from extract.client import ApiError, CreditApiClient
from extract.graphql_client import GraphQLCreditApiClient

ROOT = pathlib.Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("mock_api_main", ROOT / "mock_api" / "main.py")
main = importlib.util.module_from_spec(spec)
sys.modules["mock_api_main"] = main      # strawberry looks the module up by name
spec.loader.exec_module(main)

KEY = {"X-API-Key": "dev-key-change-me"}
COLS = ("payment_id,account_id,statement_id,event_type,amount_cents,currency,method,status,"
        "reversal_of,attempt,event_ts,updated_at,is_dirty")


@pytest.fixture
def client(tmp_path, monkeypatch):
    path = tmp_path / "credit.db"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE meta (k TEXT, v TEXT)")
    con.execute("INSERT INTO meta VALUES ('drift', 'none')")
    con.execute(f"CREATE TABLE payments ({COLS})")
    for i in range(1, 6):
        con.execute("INSERT INTO payments VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (f"P{i}", f"A{i}", None, "PAYMENT", i * 2500, "USD", "MANUAL", "POSTED", None, 1,
                     f"2026-12-01T0{i}:00:00Z", f"2026-12-01T0{i}:00:00Z", 0))
    # a dirty row: no account id and no amount, like the real source sometimes sends
    con.execute("INSERT INTO payments VALUES ('P6',NULL,NULL,'PAYMENT',NULL,'USD','MANUAL','POSTED',NULL,1,"
                "'2026-12-01T06:00:00Z','2026-12-01T06:00:00Z',1)")
    con.commit()
    con.close()
    monkeypatch.setattr(main, "DB", str(path))
    monkeypatch.setattr(main, "FLAKY", 0.0)
    monkeypatch.setattr(main, "THROTTLE", 0.0)
    tc = TestClient(main.app)

    def fake_get(self, path, params, body=None):       # route the client's calls into the test app
        r = tc.post(path, json=body, headers=KEY) if body is not None else tc.get(path, params=params, headers=KEY)
        r.raise_for_status()
        return r.json()
    monkeypatch.setattr(CreditApiClient, "_get", fake_get)
    tc.db_path = path
    return tc


def gql(tc, query, headers=KEY):
    return tc.post("/graphql", json={"query": query}, headers=headers)


def test_graphql_requires_api_key(client):
    r = gql(client, "{ payments(first: 1) { data { paymentId } } }", headers={})
    assert r.status_code == 401


def test_graphql_returns_the_same_rows_as_rest(client):
    rest = client.get("/v1/payments?first=10", headers=KEY).json()["data"]
    api = GraphQLCreditApiClient("http://x", "k")
    pages = list(api.pages("payments", first=10))
    assert len(pages) == 1
    assert pages[0][1]["data"] == rest            # including the dirty row with nulls


def test_graphql_pages_follow_the_cursor_like_rest(client):
    rest_pages = list(CreditApiClient("http://x", "k").pages("payments", first=4))
    gql_pages = list(GraphQLCreditApiClient("http://x", "k").pages("payments", first=4))
    assert len(gql_pages) == 2
    assert [p[0] for p in gql_pages] == [p[0] for p in rest_pages]
    assert [p[1]["data"] for p in gql_pages] == [p[1]["data"] for p in rest_pages]
    assert gql_pages[0][1]["page_info"]["has_next"] is True
    assert gql_pages[1][1]["page_info"]["has_next"] is False


def test_graphql_updated_since_filters(client):
    pages = list(GraphQLCreditApiClient("http://x", "k").pages("payments", updated_since="2026-12-01T04:00:00Z"))
    ids = [r["payment_id"] for _, b in pages for r in b["data"]]
    assert ids == ["P5", "P6"]


def test_graphql_rejects_a_bad_page_size(client):
    body = gql(client, "{ payments(first: 0) { data { paymentId } } }").json()
    assert "between 1 and 5000" in body["errors"][0]["message"]


def test_graphql_reports_breaking_drift_as_a_contract_error(client):
    con = sqlite3.connect(client.db_path)
    con.execute("UPDATE meta SET v='breaking' WHERE k='drift'")
    con.commit()
    con.close()
    with pytest.raises(ApiError, match="schema contract"):
        list(GraphQLCreditApiClient("http://x", "k").pages("payments"))


def test_graphql_client_refuses_other_resources(client):
    with pytest.raises(ApiError, match="payments only"):
        list(GraphQLCreditApiClient("http://x", "k").pages("accounts"))