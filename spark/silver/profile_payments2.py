"""Second look at payments: retries and reversals."""
from pyspark.sql import functions as F
from common import get_spark, read_bronze

spark = get_spark("profile-payments-2")
p = read_bronze(spark, "payments")

print("== event_type x status x attempt x method")
p.groupBy("event_type", "status", "attempt", "method").count() \
 .orderBy("event_type", "status", "attempt", "method").show(20, False)

cols = ["payment_id", "account_id", "amount", "method", "status", "attempt", "event_ts", "statement_id"]
print("== FAILED samples")
p.filter("status = 'FAILED'").select(*cols).show(5, False)
print("== attempt = 2 samples")
p.filter("attempt = 2").select(*cols).show(5, False)

f = p.filter("status = 'FAILED'").alias("f")
o = p.filter("status = 'POSTED' AND event_type = 'PAYMENT'").alias("o")
j = f.join(o, (F.col("f.account_id") == F.col("o.account_id"))
              & (F.col("f.amount") == F.col("o.amount"))
              & (F.col("o.event_ts") > F.col("f.event_ts")), "left")
print("FAILED rows:", f.count(),
      "| with a later POSTED payment, same account + amount:",
      j.filter("o.payment_id IS NOT NULL").select("f.payment_id").distinct().count())

r = p.filter("event_type = 'REVERSAL'").alias("r")
rj = r.join(p.alias("o"), F.col("r.reversal_of") == F.col("o.payment_id"), "left")
print("REVERSALS:", r.count(),
      "| original found:", rj.filter("o.payment_id IS NOT NULL").count(),
      "| same amount:", rj.filter("r.amount = o.amount").count(),
      "| reversal updated_at earlier than original:", rj.filter("r.updated_at < o.updated_at").count())
spark.stop()
