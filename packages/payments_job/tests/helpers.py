"""Small helpers shared by the tests: build payment rows and write them as JSON lines."""
import json

from pyspark.sql.types import LongType, StringType, StructField, StructType

COLS = ("payment_id", "account_id", "statement_id", "event_type", "amount", "currency", "method",
        "status", "reversal_of", "event_ts", "updated_at", "_ingested_at", "_batch_run_id")
SCHEMA = StructType([StructField(c, StringType()) for c in COLS] + [StructField("attempt", LongType())])


def row(**overrides):
    base = dict(payment_id="P1", account_id="A1", statement_id="S1", event_type="PAYMENT", amount="10.00",
                currency="USD", method="CARD", status="POSTED", reversal_of=None,
                event_ts="2026-11-20 10:00:00", updated_at="2026-11-20 10:00:00",
                _ingested_at="2026-11-20 11:00:00", _batch_run_id="B1", attempt=1)
    base.update(overrides)
    return base


def make_df(spark, rows):
    """A DataFrame with the full input schema (columns are strings, attempt is a long)."""
    return spark.createDataFrame([tuple(r[c.name] for c in SCHEMA.fields) for r in rows], SCHEMA)


def write_json(path, rows, drop=()):
    """Write rows as JSON lines (what an extract would drop on disk), optionally without some columns."""
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps({k: v for k, v in r.items() if k not in drop}) + "\n")
