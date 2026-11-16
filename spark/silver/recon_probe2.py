"""Compare the source API with Silver for one day: which events are missing, and where were they lost?"""
import os
import sys

sys.path.insert(0, "/workspace")
from pyspark.sql import functions as F
from common import get_spark, read_bronze
from extract.client import CreditApiClient

D = sys.argv[1] if len(sys.argv) > 1 else "2026-11-07"

client = CreditApiClient(os.environ["API_URL"], os.environ["API_KEY"])
api = {}
for _, body in client.pages("payments", updated_since="2026-11-01T00:00:00Z", first=5000):
    for r in body["data"]:
        if (r["event_ts"] and r["event_ts"].startswith(D) and r["status"] == "POSTED"
                and r["account_id"] and r["amount"] is not None):
            api[r["payment_id"]] = r
print(f"[probe2] API: {len(api)} clean POSTED events dated {D}")

spark = get_spark("recon-probe-2")
silver_ids = {r[0] for r in spark.table("credit.silver.payments")
              .filter((F.to_date("event_ts") == D) & (F.col("status") == "POSTED"))
              .select("payment_id").collect()}
bronze_ids = {r[0] for r in read_bronze(spark, "payments").select("payment_id").collect()}
print(f"[probe2] Silver: {len(silver_ids)} events dated {D}")

missing = sorted(set(api) - silver_ids)
in_bronze = len([m for m in missing if m in bronze_ids])
print(f"[probe2] in API but not in Silver: {len(missing)}  (of those, present in Bronze: {in_bronze})")
for pid in missing[:12]:
    r = api[pid]
    print(f"[probe2]   {pid} {r['event_type']} amount={r['amount']} event_ts={r['event_ts']} updated_at={r['updated_at']}")
print(f"[probe2] in Silver but not in API: {len(silver_ids - set(api))}")
spark.stop()
