"""The payment rules, taken from the Silver layer of the Revolving Credit platform
(spark/silver/common.py): validate every row with a reason code, then shape the valid rows.

Pure DataFrame functions: no I/O, so they can be tested with a small local SparkSession.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

PAYMENT_KEYS = ["payment_id", "event_type"]

# Columns the rules read. The job refuses input that does not have all of them.
REQUIRED_COLUMNS = [
    "payment_id", "account_id", "statement_id", "event_type", "amount", "currency", "method",
    "status", "reversal_of", "attempt", "event_ts", "updated_at",
]


def dedupe_latest(df: DataFrame, keys) -> DataFrame:
    """Keep one row per business key: the one with the newest updated_at."""
    w = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc(), F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def check_payments(df: DataFrame) -> DataFrame:
    """Add a _reason column: null when the row is valid, otherwise why it was rejected."""
    amt = F.col("amount").cast("decimal(18,2)")
    known_type = F.coalesce(F.col("event_type").isin("PAYMENT", "REVERSAL"), F.lit(False))
    return df.withColumn(
        "_reason",
        F.when(F.col("payment_id").isNull(), "missing_payment_id")
         .when(F.col("account_id").isNull(), "missing_account_id")
         .when(amt.isNull() | (amt <= 0), "missing_or_invalid_amount")
         .when(~known_type, "unknown_event_type")
         .when((F.col("event_type") == "REVERSAL") & F.col("reversal_of").isNull(), "reversal_without_original")
         .when(F.col("updated_at").cast("timestamp").isNull(), "invalid_updated_at"))


def shape_payments(good: DataFrame) -> DataFrame:
    """Valid rows -> Silver shape: proper types, newest version per key, signed amount, logical id."""
    amt = F.col("amount").cast("decimal(18,2)")
    silver = good.select(
        "payment_id", "account_id", "statement_id", "event_type",
        amt.alias("amount"), "currency", "method", "status", "reversal_of",
        F.col("attempt").cast("int").alias("attempt"),
        F.col("event_ts").cast("timestamp").alias("event_ts"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        "_ingested_at", "_batch_run_id")
    silver = dedupe_latest(silver, PAYMENT_KEYS)
    signed = (F.when(F.col("status") != "POSTED", F.lit(0))
               .when(F.col("event_type") == "REVERSAL", -F.col("amount"))
               .otherwise(F.col("amount")))
    logical_id = (F.when((F.col("method") == "AUTOPAY") & F.col("statement_id").isNotNull(),
                         F.concat_ws(":", F.lit("AP"), F.col("account_id"), F.col("statement_id")))
                   .when(F.col("event_type") == "REVERSAL", F.col("reversal_of"))
                   .otherwise(F.col("payment_id")))
    return (silver.withColumn("signed_amount", signed.cast("decimal(18,2)"))
                  .withColumn("logical_payment_id", logical_id))
