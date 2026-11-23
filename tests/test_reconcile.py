from decimal import Decimal
from quality.reconcile import compare
from urllib.error import HTTPError
from quality.reconcile import with_retries


def row(market, events, net):
    return {"market": market, "events": events, "net_amount": net}


def test_match_sums_methods_per_market():
    api = [row("US", 10, "100.00"), row("US", 5, "50.00")]
    gold = [row("US", 15, Decimal("150.00"))]
    assert compare(api, gold)[0]["status"] == "MATCH"


def test_event_count_mismatch():
    res = compare([row("US", 10, "100.00")], [row("US", 9, "100.00")])
    assert res[0]["status"] == "MISMATCH"


def test_amount_mismatch_by_one_cent():
    res = compare([row("US", 10, "100.00")], [row("US", 10, "99.99")])
    assert res[0]["status"] == "MISMATCH"


def test_market_missing_in_gold_is_mismatch():
    res = compare([row("US", 1, "5.00"), row("INTL", 2, "9.00")], [row("US", 1, "5.00")])
    assert {r["market"]: r["status"] for r in res} == {"US": "MATCH", "INTL": "MISMATCH"}
    
def _err(code):
    return HTTPError("http://x", code, "err", {}, None)


def test_retry_succeeds_after_transient_errors():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise _err(503)
        return "ok"

    assert with_retries(flaky, attempts=5, sleep=lambda s: None) == "ok"
    assert calls["n"] == 3


def test_retry_gives_up_after_all_attempts():
    calls = {"n": 0}

    def always():
        calls["n"] += 1
        raise _err(503)

    try:
        with_retries(always, attempts=3, sleep=lambda s: None)
        assert False
    except HTTPError:
        assert calls["n"] == 3


def test_non_retryable_error_fails_immediately():
    calls = {"n": 0}

    def forbidden():
        calls["n"] += 1
        raise _err(401)

    try:
        with_retries(forbidden, attempts=5, sleep=lambda s: None)
        assert False
    except HTTPError:
        assert calls["n"] == 1
