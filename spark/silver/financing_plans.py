"""Bronze financing-plans -> credit.silver.financing_plans."""
from pyspark.sql import functions as F
from common import NS, get_spark, read_bronze, dedupe_latest, upsert, dead_letter

RESOURCE, TABLE, KEYS = "financing-plans", f"{NS}.financing_plans", ["plan_id"]

spark = get_spark("silver-financing-plans")
raw = read_bronze(spark, RESOURCE)

principal = F.col("principal").cast("decimal(18,2)")
checked = raw.withColumn("_reason",
    F.when(F.col("plan_id").isNull(), "missing_plan_id")
     .when(F.col("account_id").isNull(), "missing_account_id")
     .when(principal.isNull() | (principal <= 0), "missing_or_invalid_principal")
     .when(F.col("end_date").cast("date") < F.col("start_date").cast("date"), "end_before_start")
     .when(F.col("updated_at").cast("timestamp").isNull(), "invalid_updated_at"))
good, bad = checked.filter("_reason IS NULL"), checked.filter("_reason IS NOT NULL")

silver = good.select(
    "plan_id", "account_id", principal.alias("principal"),
    F.col("promo_apr_bps").cast("int").alias("promo_apr_bps"),
    (F.col("promo_apr_bps") / 100).cast("decimal(5,2)").alias("promo_apr_pct"),
    F.col("start_date").cast("date").alias("start_date"),
    F.col("end_date").cast("date").alias("end_date"),
    F.datediff(F.col("end_date").cast("date"), F.col("start_date").cast("date")).alias("term_days"),
    "status",
    F.col("updated_at").cast("timestamp").alias("updated_at"),
    "_ingested_at", "_batch_run_id")
silver = dedupe_latest(silver, KEYS)

reasons = {r["_reason"]: r["count"] for r in bad.groupBy("_reason").count().collect()}
if reasons:
    dead_letter(spark, bad, RESOURCE)
mode = upsert(spark, silver, TABLE, KEYS)
print(f"[{RESOURCE}] bronze rows={raw.count()}  rejected={reasons}  silver {mode}: {spark.table(TABLE).count()} rows")
spark.stop()
