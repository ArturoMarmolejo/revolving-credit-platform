"""Why does Gold differ from the ledger on one day? Look at the events behind the numbers."""
from pyspark.sql import functions as F
from common import get_spark

spark = get_spark("recon-probe")
D = "2026-11-06"

p = spark.table("credit.silver.payments").withColumn("d", F.to_date("event_ts"))
day = p.filter(F.col("d") == D)

print("== 1. events dated", D)
(day.groupBy("event_type", "status", "method")
    .agg(F.count("*").alias("n"), F.sum("amount").alias("amount"))
    .orderBy("event_type", "status", "method").show(20, False))

print("== 2. reversals dated", D, "and the date of the payment each one reverses")
rev = day.filter("event_type = 'REVERSAL'").alias("r")
(rev.join(p.alias("o"), F.col("r.reversal_of") == F.col("o.payment_id"))
    .select(F.col("r.payment_id").alias("reversal"), F.col("r.amount").alias("amount"),
            F.col("o.d").alias("original_date")).show(20, False))

print("== 3. payments dated", D, "that were reversed (on which date?)")
later = (p.filter("event_type = 'REVERSAL'")
          .select(F.col("reversal_of").alias("orig_id"), F.col("d").alias("reversal_date"),
                  F.col("amount").alias("rev_amount")))
(day.filter("event_type = 'PAYMENT'")
    .join(later, day.payment_id == later.orig_id)
    .select("payment_id", "amount", "status", "reversal_date", "rev_amount").show(20, False))
spark.stop()
