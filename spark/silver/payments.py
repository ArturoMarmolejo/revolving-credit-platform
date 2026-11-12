"""Bronze payments -> credit.silver.payments (event level) + credit.silver.payments_logical."""
from pyspark.sql import functions as F
from common import NS, get_spark, read_bronze, dedupe_latest, upsert, dead_letter

RESOURCE, TABLE, KEYS = "payments", f"{NS}.payments", ["payment_id", "event_type"]
LOGICAL = f"{NS}.payments_logical"

spark = get_spark("silver-payments")
raw = read_bronze(spark, RESOURCE)

# 1. validate: every bad row gets a reason code
amt = F.col("amount").cast("decimal(18,2)")
known_type = F.coalesce(F.col("event_type").isin("PAYMENT", "REVERSAL"), F.lit(False))
checked = raw.withColumn("_reason",
    F.when(F.col("payment_id").isNull(), "missing_payment_id")
     .when(F.col("account_id").isNull(), "missing_account_id")
     .when(amt.isNull() | (amt <= 0), "missing_or_invalid_amount")
     .when(~known_type, "unknown_event_type")
     .when((F.col("event_type") == "REVERSAL") & F.col("reversal_of").isNull(), "reversal_without_original")
     .when(F.col("updated_at").cast("timestamp").isNull(), "invalid_updated_at"))
good, bad = checked.filter("_reason IS NULL"), checked.filter("_reason IS NOT NULL")

# 2. cast to proper types
silver = good.select(
    "payment_id", "account_id", "statement_id", "event_type",
    amt.alias("amount"), "currency", "method", "status", "reversal_of",
    F.col("attempt").cast("int").alias("attempt"),
    F.col("event_ts").cast("timestamp").alias("event_ts"),
    F.col("updated_at").cast("timestamp").alias("updated_at"),
    "_ingested_at", "_batch_run_id")

# 3. newest version per event, then derived columns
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

# 4. dead letter + MERGE
reasons = {r["_reason"]: r["count"] for r in bad.groupBy("_reason").count().collect()}
if reasons:
    dead_letter(spark, bad, RESOURCE)
mode = upsert(spark, silver, TABLE, KEYS)

# 5. logical payments: collapse AutoPay retries, net reversals (order-independent sums)
ev = spark.table(TABLE)
is_pay = F.col("event_type") == "PAYMENT"
logical = (ev.groupBy("logical_payment_id").agg(
    F.min("account_id").alias("account_id"),
    F.max("statement_id").alias("statement_id"),
    F.max("method").alias("method"),
    F.count(F.when(is_pay, 1)).alias("attempts"),
    F.max(F.when(is_pay & (F.col("status") == "POSTED"), 1).otherwise(0)).alias("collected"),
    F.max(F.when(F.col("event_type") == "REVERSAL", 1).otherwise(0)).alias("reversed"),
    F.sum("signed_amount").alias("net_amount"),
    F.min("event_ts").alias("first_event_ts"),
    F.max("event_ts").alias("last_event_ts"))
  .withColumn("final_status", F.when(F.col("collected") == 0, "FAILED")
                               .when(F.col("reversed") == 1, "REVERSED")
                               .otherwise("POSTED"))
  .drop("collected", "reversed"))
logical.writeTo(LOGICAL).using("iceberg").createOrReplace()

print(f"[{RESOURCE}] bronze rows={raw.count()}  rejected={reasons}  silver {mode}: "
      f"{spark.table(TABLE).count()} events, {spark.table(LOGICAL).count()} logical payments")
spark.stop()

# 866 745 1749 Assuriont
