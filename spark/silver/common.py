"""Shared helpers for the Silver jobs."""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

NS = "credit.silver"
BRONZE = "hdfs:///bronze"
DEAD = f"{NS}.dead_letter"


def get_spark(name):
    spark = (SparkSession.builder.appName(name)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    return spark


def read_bronze(spark, resource):
    """Unwrap the envelope: one row per record, plus lineage columns."""
    raw = spark.read.json(f"{BRONZE}/{resource}/*/*/*.json")
    return (raw.select(F.col("_meta.batch_run_id").alias("_batch_run_id"),
                       F.col("_meta.ingested_at").alias("_ingested_at"),
                       F.explode("payload.data").alias("r"))
               .select("_batch_run_id", "_ingested_at", "r.*"))


def business_cols(df):
    return [c for c in df.columns if not c.startswith("_")]


def dedupe_latest(df, keys):
    """Keep one row per business key: the one with the newest updated_at."""
    w = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc(), F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def table_exists(spark, table):
    try:
        spark.table(table)
        return True
    except Exception:
        return False


def upsert(spark, df, table, keys):
    """Create the Iceberg table on first run, then MERGE on the business key."""
    if not table_exists(spark, table):
        df.writeTo(table).using("iceberg").create()
        return "created"
    df.createOrReplaceTempView("src")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"""MERGE INTO {table} t USING src s ON {on}
                  WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
                  WHEN NOT MATCHED THEN INSERT *""")
    return "merged"


def dead_letter(spark, bad, resource):
    """Store rejected rows with a reason. Re-runs do not duplicate them (hash key)."""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {DEAD} (
        dl_key STRING, resource STRING, reason STRING, raw STRING,
        batch_run_id STRING, ingested_at STRING, dead_lettered_at TIMESTAMP) USING iceberg""")
    out = (bad.select(F.col("_reason").alias("reason"),
                      F.to_json(F.struct(*business_cols(bad.drop("_reason"))),
                                {"ignoreNullFields": "false"}).alias("raw"),
                      F.col("_batch_run_id").alias("batch_run_id"),
                      F.col("_ingested_at").alias("ingested_at"))
              .withColumn("resource", F.lit(resource))
              .withColumn("dl_key", F.sha2(F.concat_ws("|", "resource", "reason", "raw"), 256))
              .dropDuplicates(["dl_key"])
              .withColumn("dead_lettered_at", F.current_timestamp())
              .select("dl_key", "resource", "reason", "raw", "batch_run_id", "ingested_at", "dead_lettered_at"))
    out.createOrReplaceTempView("dl_src")
    spark.sql(f"MERGE INTO {DEAD} t USING dl_src s ON t.dl_key = s.dl_key WHEN NOT MATCHED THEN INSERT *")




# ---------- payment rules: ONE copy, used by the batch Silver job and by the streaming job ----------
PAYMENT_KEYS = ["payment_id", "event_type"]


def check_payments(df):
    """Add _reason: the first rule a payment event breaks, or NULL when it is valid."""
    amt = F.col("amount").cast("decimal(18,2)")
    known_type = F.coalesce(F.col("event_type").isin("PAYMENT", "REVERSAL"), F.lit(False))
    return df.withColumn("_reason",
        F.when(F.col("payment_id").isNull(), "missing_payment_id")
         .when(F.col("account_id").isNull(), "missing_account_id")
         .when(amt.isNull() | (amt <= 0), "missing_or_invalid_amount")
         .when(~known_type, "unknown_event_type")
         .when((F.col("event_type") == "REVERSAL") & F.col("reversal_of").isNull(), "reversal_without_original")
         .when(F.col("updated_at").cast("timestamp").isNull(), "invalid_updated_at"))


def shape_payments(good):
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
