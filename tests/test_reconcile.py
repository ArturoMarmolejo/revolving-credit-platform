from decimal import Decimal
from quality.reconcile import compare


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
