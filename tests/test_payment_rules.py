import os
import sys
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")       # skipped where Spark is not installed (the CI tests job)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark", "silver"))

from pyspark.sql import SparkSession                                   # noqa: E402
from pyspark.sql.types import LongType, StringType, StructField, StructType  # noqa: E402
from common import check_payments, shape_payments                      # noqa: E402

COLS = ("payment_id", "account_id", "statement_id", "event_type", "amount", "currency", "method",
        "status", "reversal_of", "event_ts", "updated_at", "_ingested_at", "_batch_run_id")
SCHEMA = StructType([StructField(c, StringType()) for c in COLS] + [StructField("attempt", LongType())])


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("payment-rules-test")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def row(**kw):
    base = dict(payment_id="P1", account_id="A1", statement_id="S1", event_type="PAYMENT", amount="10.00",
                currency="USD", method="CARD", status="POSTED", reversal_of=None,
                event_ts="2026-11-01T10:00:00Z", updated_at="2026-11-01T10:00:00Z",
                _ingested_at="t", _batch_run_id="b", attempt=1)
    base.update(kw)
    return tuple(base[c] for c in COLS) + (base["attempt"],)


def reasons(spark, **kw):
    df = spark.createDataFrame([row(**kw)], SCHEMA)
    return check_payments(df).collect()[0]["_reason"]


def test_valid_payment_has_no_reason(spark):
    assert reasons(spark) is None


@pytest.mark.parametrize("change,expected", [
    ({"payment_id": None}, "missing_payment_id"),
    ({"account_id": None}, "missing_account_id"),
    ({"amount": "0"}, "missing_or_invalid_amount"),
    ({"amount": None}, "missing_or_invalid_amount"),
    ({"event_type": "REFUND"}, "unknown_event_type"),
    ({"event_type": "REVERSAL", "reversal_of": None}, "reversal_without_original"),
    ({"updated_at": "not-a-date"}, "invalid_updated_at"),
])
def test_each_rule_gives_its_reason(spark, change, expected):
    assert reasons(spark, **change) == expected


def shaped(spark, rows):
    df = spark.createDataFrame(rows, SCHEMA)
    return {r["payment_id"]: r for r in shape_payments(check_payments(df).filter("_reason IS NULL")).collect()}


def test_reversal_is_negative_and_points_to_the_original(spark):
    out = shaped(spark, [row(payment_id="R1", event_type="REVERSAL", reversal_of="P1", amount="4.00")])
    assert out["R1"]["signed_amount"] == Decimal("-4.00") and out["R1"]["logical_payment_id"] == "P1"


def test_failed_payment_counts_zero(spark):
    assert shaped(spark, [row(status="FAILED")])["P1"]["signed_amount"] == Decimal("0.00")


def test_autopay_retries_share_one_logical_id(spark):
    out = shaped(spark, [row(payment_id="P1", method="AUTOPAY", attempt=1),
                         row(payment_id="P2", method="AUTOPAY", attempt=2)])
    assert out["P1"]["logical_payment_id"] == out["P2"]["logical_payment_id"] == "AP:A1:S1"


def test_newest_version_wins(spark):
    out = shaped(spark, [row(status="PENDING", updated_at="2026-11-01T10:00:00Z"),
                         row(status="POSTED", updated_at="2026-11-02T10:00:00Z")])
    assert out["P1"]["status"] == "POSTED"
