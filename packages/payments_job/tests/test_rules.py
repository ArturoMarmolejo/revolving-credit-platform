"""The payment rules on a local SparkSession (the PySpark transformation tests)."""
from decimal import Decimal

import pytest

from payments_job.rules import check_payments, shape_payments
from helpers import make_df, row


def test_valid_row_has_no_reason(spark):
    result = check_payments(make_df(spark, [row()]))
    assert result.collect()[0]["_reason"] is None


@pytest.mark.parametrize("overrides,expected", [
    ({"payment_id": None}, "missing_payment_id"),
    ({"account_id": None}, "missing_account_id"),
    ({"amount": None}, "missing_or_invalid_amount"),
    ({"amount": "0"}, "missing_or_invalid_amount"),
    ({"amount": "-5.00"}, "missing_or_invalid_amount"),
    ({"amount": "abc"}, "missing_or_invalid_amount"),
    ({"event_type": "TRANSFER"}, "unknown_event_type"),
    ({"event_type": None}, "unknown_event_type"),
    ({"event_type": "REVERSAL", "reversal_of": None}, "reversal_without_original"),
    ({"updated_at": "not-a-date"}, "invalid_updated_at"),
])
def test_each_bad_row_gets_its_reason_code(spark, overrides, expected):
    result = check_payments(make_df(spark, [row(**overrides)]))
    assert result.collect()[0]["_reason"] == expected


def test_reversal_is_negative_and_points_to_the_original(spark):
    rows = [row(payment_id="R1", event_type="REVERSAL", reversal_of="P1", amount="10.00")]
    out = shape_payments(make_df(spark, rows)).collect()[0]
    assert out["signed_amount"] == Decimal("-10.00")
    assert out["logical_payment_id"] == "P1"


def test_failed_payment_counts_as_zero(spark):
    out = shape_payments(make_df(spark, [row(status="FAILED", amount="25.00")])).collect()[0]
    assert out["signed_amount"] == Decimal("0.00")


def test_autopay_retries_share_one_logical_id(spark):
    rows = [row(payment_id="X1", method="AUTOPAY", statement_id="S1", attempt=1, status="FAILED"),
            row(payment_id="X2", method="AUTOPAY", statement_id="S1", attempt=2)]
    ids = {r["logical_payment_id"] for r in shape_payments(make_df(spark, rows)).collect()}
    assert ids == {"AP:A1:S1"}


def test_newest_version_of_an_event_wins(spark):
    rows = [row(amount="10.00", updated_at="2026-11-20 10:00:00"),
            row(amount="12.50", updated_at="2026-11-20 12:00:00")]
    out = shape_payments(make_df(spark, rows)).collect()
    assert len(out) == 1 and out[0]["amount"] == Decimal("12.50")


def test_amount_becomes_decimal_with_two_places(spark):
    schema = dict(shape_payments(make_df(spark, [row()])).dtypes)
    assert schema["amount"] == "decimal(18,2)" and schema["signed_amount"] == "decimal(18,2)"
