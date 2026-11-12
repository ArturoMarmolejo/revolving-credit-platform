"""Row counts of every Silver table."""
from common import get_spark

spark = get_spark("silver-summary")
for t in ["accounts", "statements", "payments", "payments_logical", "financing_plans", "dead_letter"]:
    print(f"[summary] {t}: {spark.table('credit.silver.' + t).count()}")
spark.stop()
