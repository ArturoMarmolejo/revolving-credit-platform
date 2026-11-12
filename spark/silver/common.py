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
