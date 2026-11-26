"""Structured Streaming: Kafka payments.events -> credit.silver.payments_stream (Iceberg).

Every micro-batch is validated with the same rules as the batch Silver job, deduplicated, and
MERGEd by (payment_id, event_type). The MERGE makes replays harmless; the checkpoint on HDFS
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
from common import NS, dead_letter, dedupe_latest, get_spark, upsert         # noqa: E402

TOPIC = "payments.events"
TABLE, KEYS = f"{NS}.payments_stream", ["payment_id", "event_type"]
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

    # 1. same validation rules as spark/silver/payments.py
    amt = F.col("amount").cast("decimal(18,2)")
    known_type = F.coalesce(F.col("event_type").isin("PAYMENT", "REVERSAL"), F.lit(False))
    checked = parsed.withColumn("_reason",
        F.when(F.col("payment_id").isNull(), "missing_payment_id")
         .when(F.col("account_id").isNull(), "missing_account_id")
         .when(amt.isNull() | (amt <= 0), "missing_or_invalid_amount")
         .when(~known_type, "unknown_event_type")
         .when((F.col("event_type") == "REVERSAL") & F.col("reversal_of").isNull(), "reversal_without_original")
         .when(F.col("updated_at").cast("timestamp").isNull(), "invalid_updated_at"))
    good, bad = checked.filter("_reason IS NULL"), checked.filter("_reason IS NOT NULL")

    # 2. types, newest version per key inside the batch, derived columns
    silver = good.select(
        "payment_id", "account_id", "statement_id", "event_type",
        amt.alias("amount"), "currency", "method", "status", "reversal_of",
        F.col("attempt").cast("int").alias("attempt"),
        F.col("event_ts").cast("timestamp").alias("event_ts"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        "_ingested_at", "_batch_run_id")
    silver = dedupe_latest(silver, KEYS)
    signed = (F.when(F.col("status") != "POSTED", F.lit(0))
               .when(F.col("event_type") == "REVERSAL", -F.col("amount"))
               .otherwise(F.col("amount")))
    logical_id = (F.when((F.col("method") == "AUTOPAY") & F.col("statement_id").isNotNull(),
                         F.concat_ws(":", F.lit("AP"), F.col("account_id"), F.col("statement_id")))
                   .when(F.col("event_type") == "REVERSAL", F.col("reversal_of"))
                   .otherwise(F.col("payment_id")))
    silver = (silver.withColumn("signed_amount", signed.cast("decimal(18,2)"))
                    .withColumn("logical_payment_id", logical_id))

    # 3. rejected rows to the shared dead-letter table, the rest MERGEd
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
