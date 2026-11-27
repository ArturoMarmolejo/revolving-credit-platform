from decimal import Decimal

from quality.reconcile_stream import evaluate

GOOD = {"batch_events": 10, "stream_events": 10, "only_stream": 0, "only_batch": 0,
        "differing": 0, "batch_net": Decimal("100.00"), "stream_net": Decimal("100.00")}


def test_all_equal_is_match():
    assert evaluate(GOOD) == "MATCH"


def test_missing_on_either_side_is_mismatch():
    assert evaluate({**GOOD, "only_stream": 1}) == "MISMATCH"
    assert evaluate({**GOOD, "only_batch": 1}) == "MISMATCH"


def test_differing_row_is_mismatch():
    assert evaluate({**GOOD, "differing": 1}) == "MISMATCH"


def test_one_cent_in_the_totals_is_mismatch():
    assert evaluate({**GOOD, "stream_net": Decimal("100.01")}) == "MISMATCH"


def test_different_counts_are_mismatch():
    assert evaluate({**GOOD, "stream_events": 9}) == "MISMATCH"
