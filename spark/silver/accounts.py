"""Bronze accounts -> credit.silver.accounts (typed, validated, deduplicated, MERGEd)."""
from pyspark.sql import functions as F
from common import NS, get_spark, read_bronze, dedupe_latest, upsert, dead_letter

RESOURCE, TABLE, KEYS = "accounts", f"{NS}.accounts", ["account_id"]

spark = get_spark("silver-accounts")
raw = read_bronze(spark, RESOURCE)

# 1. validate: tag each bad row with a reason
checked = raw.withColumn("_reason",
    F.when(F.col("account_id").isNull(), "missing_account_id")
     .when(F.col("credit_limit").cast("decimal(18,2)").isNull(), "missing_or_invalid_credit_limit")
     .when(F.col("updated_at").cast("timestamp").isNull(), "invalid_updated_at"))
good, bad = checked.filter("_reason IS NULL"), checked.filter("_reason IS NOT NULL")

# 2. cast to proper types
silver = good.select(
    "account_id", "customer_token", "market", "status",
    F.col("credit_limit").cast("decimal(18,2)").alias("credit_limit"),
    F.col("apr_bps").cast("int").alias("apr_bps"),
    (F.col("apr_bps") / 100).cast("decimal(5,2)").alias("apr_pct"),
    (F.col("autopay_enabled") == 1).alias("autopay_enabled"),
    F.col("opened_date").cast("date").alias("opened_date"),
    F.col("updated_at").cast("timestamp").alias("updated_at"),
    "_ingested_at", "_batch_run_id")

# 3. one row per account (newest wins), then MERGE
silver = dedupe_latest(silver, KEYS)
n_bad = bad.count()
if n_bad:
    dead_letter(spark, bad, RESOURCE)
mode = upsert(spark, silver, TABLE, KEYS)

print(f"[{RESOURCE}] bronze rows={raw.count()}  rejected={n_bad}  silver table {mode}: "
      f"{spark.table(TABLE).count()} rows")
spark.stop()
