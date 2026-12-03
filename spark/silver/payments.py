"""Bronze payments -> credit.silver.payments (event level) + credit.silver.payments_logical."""
from pyspark.sql import functions as F
from common import NS, PAYMENT_KEYS, get_spark, read_bronze, check_payments, shape_payments, upsert, dead_letter

RESOURCE, TABLE, KEYS = "payments", f"{NS}.payments", PAYMENT_KEYS
LOGICAL = f"{NS}.payments_logical"

spark = get_spark("silver-payments")
raw = read_bronze(spark, RESOURCE)

# 1. validate: every bad row gets a reason code (the rules live in common.py, shared with streaming)
checked = check_payments(raw)
good, bad = checked.filter("_reason IS NULL"), checked.filter("_reason IS NOT NULL")

# 2. proper types, newest version per event, derived columns (also in common.py)
silver = shape_payments(good)

# 3. dead letter + MERGE
reasons = {r["_reason"]: r["count"] for r in bad.groupBy("_reason").count().collect()}
if reasons:
    dead_letter(spark, bad, RESOURCE)
mode = upsert(spark, silver, TABLE, KEYS)

# 4. logical payments: collapse AutoPay retries, net reversals (order-independent sums)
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
