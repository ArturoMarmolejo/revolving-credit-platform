"""Structured Streaming: Kafka payments.events -> credit.silver.payments_stream (Iceberg).

Every micro-batch is validated and shaped by the SAME functions as the batch Silver job
(check_payments and shape_payments in spark/silver/common.py), then MERGEd by
(payment_id, event_type). The MERGE makes replays harmless; the checkpoint on HDFS
makes a restart resume exactly after the last committed batch.

Run:  spark-submit streaming/stream_payments.py --mode once         # drain the topic, then stop
      spark-submit streaming/stream_payments.py --mode continuous   # keep running
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark", "silver"))

from pyspark.sql import functions as F                      # noqa: E402
from pyspark.sql.types import LongType, StringType, StructField, StructType  # noqa: E402
from common import (NS, PAYMENT_KEYS, check_payments, dead_letter, get_spark,  # noqa: E402
                    shape_payments, upsert)

TOPIC = "payments.events"
TABLE, KEYS = f"{NS}.payments_stream", PAYMENT_KEYS
CHECKPOINT = "hdfs://namenode:8020/checkpoints/payments_stream"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

SCHEMA = StructType(
    [StructField(n, StringType()) for n in
     ("payment_id", "account_id", "statement_id", "event_type", "amount", "currency", "method",
      "status", "reversal_of", "event_ts", "updated_at", "produced_at")]
    + [StructField("attempt", LongType())])


def process(batch_df, batch_id):
    """Runs once per micro-batch, as ordinary batch code."""
    if batch_df.isEmpty():
        return
    spark = batch_df.sparkSession
    parsed = (batch_df.select(F.from_json("raw", SCHEMA).alias("r"), "_kafka_ts")
              .select("r.*", F.col("_kafka_ts").cast("string").alias("_ingested_at"))
              .drop("produced_at")
              .withColumn("_batch_run_id", F.lit(f"kafka-{batch_id}")))

    # 1. the same validation and shaping as spark/silver/payments.py (shared code in common.py)
    checked = check_payments(parsed)
    good, bad = checked.filter("_reason IS NULL"), checked.filter("_reason IS NOT NULL")
    silver = shape_payments(good)

    # 2. rejected rows to the shared dead-letter table, the rest MERGEd
    n_bad = bad.count()
    if n_bad:
        dead_letter(spark, bad, "payments_stream")
    mode = upsert(spark, silver, TABLE, KEYS)
    print(f"[stream] batch {batch_id}: in={batch_df.count()} rejected={n_bad} table {mode}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["once", "continuous"], default="once")
    ap.add_argument("--max-per-batch", type=int, default=5000)
    a = ap.parse_args()

    spark = get_spark("stream-payments")
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", BOOTSTRAP)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", a.max_per_batch)
              .option("failOnDataLoss", "false")
              .load()
              .select(F.col("value").cast("string").alias("raw"), F.col("timestamp").alias("_kafka_ts")))

    writer = (source.writeStream.foreachBatch(process)
              .option("checkpointLocation", CHECKPOINT))
    writer = writer.trigger(availableNow=True) if a.mode == "once" else writer.trigger(processingTime="10 seconds")
    query = writer.start()
    query.awaitTermination()
    print(f"[stream] done, table now has {spark.table(TABLE).count()} events")
    spark.stop()


if __name__ == "__main__":
    main()
