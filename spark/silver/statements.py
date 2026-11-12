"""Bronze statements -> credit.silver.statements."""
from pyspark.sql import functions as F
from common import NS, get_spark, read_bronze, dedupe_latest, upsert, dead_letter

RESOURCE, TABLE, KEYS = "statements", f"{NS}.statements", ["statement_id"]

spark = get_spark("silver-statements")
raw = read_bronze(spark, RESOURCE)

bal = F.col("closing_balance").cast("decimal(18,2)")
due = F.col("minimum_due").cast("decimal(18,2)")
checked = raw.withColumn("_reason",
    F.when(F.col("statement_id").isNull(), "missing_statement_id")
     .when(F.col("account_id").isNull(), "missing_account_id")
     .when(bal.isNull(), "missing_or_invalid_closing_balance")
     .when(due.isNull(), "missing_or_invalid_minimum_due")
     .when(F.col("period_end").cast("date") < F.col("period_start").cast("date"), "period_end_before_start")
     .when(F.col("updated_at").cast("timestamp").isNull(), "invalid_updated_at"))
good, bad = checked.filter("_reason IS NULL"), checked.filter("_reason IS NOT NULL")

silver = good.select(
    "statement_id", "account_id",
    F.col("period_start").cast("date").alias("period_start"),
    F.col("period_end").cast("date").alias("period_end"),
    bal.alias("closing_balance"), due.alias("minimum_due"),
    F.col("due_date").cast("date").alias("due_date"),
    F.col("updated_at").cast("timestamp").alias("updated_at"),
    "_ingested_at", "_batch_run_id")
silver = dedupe_latest(silver, KEYS)

reasons = {r["_reason"]: r["count"] for r in bad.groupBy("_reason").count().collect()}
if reasons:
    dead_letter(spark, bad, RESOURCE)
mode = upsert(spark, silver, TABLE, KEYS)
print(f"[{RESOURCE}] bronze rows={raw.count()}  rejected={reasons}  silver {mode}: {spark.table(TABLE).count()} rows")
spark.stop()
