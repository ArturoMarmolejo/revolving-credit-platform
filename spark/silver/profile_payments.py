"""Look at the real payment data before writing the rules."""
from pyspark.sql import functions as F
from common import get_spark, read_bronze

spark = get_spark("profile-payments")
p = read_bronze(spark, "payments")

print("ROWS", p.count(), "| DISTINCT payment_id", p.select("payment_id").distinct().count())
print("DUPLICATE (payment_id, event_type) groups:",
      p.groupBy("payment_id", "event_type").count().filter("count > 1").count())
for c in ["event_type", "status", "method", "attempt", "currency"]:
    print("== value counts:", c)
    p.groupBy(c).count().orderBy(F.desc("count")).show(10, False)
print("== reversal sample")
p.filter("reversal_of IS NOT NULL").show(5, False)
print("== dirty rows (null account or amount)")
p.filter("account_id IS NULL OR amount IS NULL").show(5, False)
spark.stop()
