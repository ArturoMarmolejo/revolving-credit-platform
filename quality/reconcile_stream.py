"""Reconcile the streaming table with the batch Silver table. Zero tolerance.

Window: from the oldest updated_at in the stream to the older of the two tables' newest
updated_at, so both sides could have seen every row compared. Every run is logged to
credit.silver.stream_reconciliation_log; exit 1 on any difference.
Run:  spark-submit quality/reconcile_stream.py
"""
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal

BATCH, STREAM = "credit.silver.payments", "credit.silver.payments_stream"
LOG = "credit.silver.stream_reconciliation_log"


def evaluate(c):
    """Pure function: dict of counts and sums -> MATCH or MISMATCH."""
    clean = (c["only_stream"] == 0 and c["only_batch"] == 0 and c["differing"] == 0
             and c["batch_events"] == c["stream_events"]
             and Decimal(c["batch_net"]) == Decimal(c["stream_net"]))
    return "MATCH" if clean else "MISMATCH"


def format_line(c, status, lo, hi):
    return (f"[stream-recon] {lo} .. {hi}  batch={c['batch_events']}/{c['batch_net']} "
            f"stream={c['stream_events']}/{c['stream_net']}  only_stream={c['only_stream']} "
            f"only_batch={c['only_batch']} differing={c['differing']}  {status}")


def main():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark", "silver"))
    from common import get_spark
    from pyspark.sql import functions as F
    from pyspark.sql.types import (DecimalType, LongType, StringType, StructField,
                                   StructType, TimestampType)

    spark = get_spark("reconcile-stream")
    b_all, s_all = spark.table(BATCH), spark.table(STREAM)
    lo = s_all.agg(F.min("updated_at")).first()[0]
    s_hi, b_hi = s_all.agg(F.max("updated_at")).first()[0], b_all.agg(F.max("updated_at")).first()[0]
    if lo is None:
        print("[stream-recon] the stream table is empty: nothing to compare")
        sys.exit(1)
    hi = min(s_hi, b_hi)

    def window(df):
        return df.filter((F.col("updated_at") >= F.lit(lo)) & (F.col("updated_at") <= F.lit(hi)))

    b, s = window(b_all).alias("b"), window(s_all).alias("s")
    on = [F.col("b.payment_id") == F.col("s.payment_id"), F.col("b.event_type") == F.col("s.event_type")]
    both = F.col("b.payment_id").isNotNull() & F.col("s.payment_id").isNotNull()
    row = (b.join(s, on, "full_outer").agg(
        F.count(F.when(F.col("b.payment_id").isNotNull(), 1)).alias("batch_events"),
        F.count(F.when(F.col("s.payment_id").isNotNull(), 1)).alias("stream_events"),
        F.count(F.when(F.col("b.payment_id").isNull(), 1)).alias("only_stream"),
        F.count(F.when(F.col("s.payment_id").isNull(), 1)).alias("only_batch"),
        F.count(F.when(both & ((F.col("b.signed_amount") != F.col("s.signed_amount"))
                               | (F.col("b.status") != F.col("s.status"))), 1)).alias("differing"),
        F.coalesce(F.sum("b.signed_amount"), F.lit(0)).cast("decimal(18,2)").alias("batch_net"),
        F.coalesce(F.sum("s.signed_amount"), F.lit(0)).cast("decimal(18,2)").alias("stream_net"),
    ).first().asDict())

    status = evaluate(row)
    schema = StructType([
        StructField("run_ts", TimestampType()), StructField("window_from", TimestampType()),
        StructField("window_to", TimestampType()), StructField("batch_events", LongType()),
        StructField("stream_events", LongType()), StructField("only_stream", LongType()),
        StructField("only_batch", LongType()), StructField("differing", LongType()),
        StructField("batch_net", DecimalType(18, 2)), StructField("stream_net", DecimalType(18, 2)),
        StructField("status", StringType())])
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {LOG} (run_ts TIMESTAMP, window_from TIMESTAMP,
        window_to TIMESTAMP, batch_events BIGINT, stream_events BIGINT, only_stream BIGINT,
        only_batch BIGINT, differing BIGINT, batch_net DECIMAL(18,2), stream_net DECIMAL(18,2),
        status STRING) USING iceberg""")
    spark.createDataFrame([(datetime.now(timezone.utc).replace(tzinfo=None), lo, hi, row["batch_events"],
                            row["stream_events"], row["only_stream"], row["only_batch"], row["differing"],
                            row["batch_net"], row["stream_net"], status)], schema).writeTo(LOG).append()
    print(format_line(row, status, lo, hi))
    spark.stop()
    sys.exit(0 if status == "MATCH" else 1)


if __name__ == "__main__":
    main()
