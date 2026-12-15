"""Controlled demo of the Silver MERGE on a scratch table (dropped at the end).
Shows: first load, same day twice, updated record, stale late record, new late record, full replay."""
from pyspark.sql import functions as F
from common import NS, get_spark, upsert

spark = get_spark("incremental-demo")
T, KEYS = f"{NS}.incr_demo", ["payment_id"]
spark.sql(f"DROP TABLE IF EXISTS {T}")


def batch(rows):
    df = spark.createDataFrame(rows, "payment_id string, status string, updated_at string")
    return df.withColumn("updated_at", F.to_timestamp("updated_at"))


def state(label):
    r = spark.sql(f"""SELECT count(*) n, count(DISTINCT payment_id) k,
                      sum(xxhash64(payment_id, status, updated_at)) ck FROM {T}""").first()
    status = {x["payment_id"]: x["status"] for x in spark.table(T).collect()}
    print(f"[demo] {label}: rows={r['n']} keys={r['k']} checksum={r['ck']} status={dict(sorted(status.items()))}")
    return r["n"], r["ck"], status


DAY1 = [("P1", "POSTED", "2026-11-01 10:00:00"), ("P2", "PENDING", "2026-11-01 10:00:00"),
        ("P3", "POSTED", "2026-11-01 10:00:00")]
UPDATE = [("P2", "POSTED", "2026-11-01 11:00:00")]            # P2 changed later in the day
STALE_LATE = [("P1", "FAILED", "2026-11-01 09:00:00")]        # older version of P1 arrives late
NEW_LATE = [("P4", "POSTED", "2026-11-01 08:00:00")]          # a record we never saw, stamped earlier than all

print("[demo] mode:", upsert(spark, batch(DAY1), T, KEYS))
n1, c1, _ = state("1 first load")

upsert(spark, batch(DAY1), T, KEYS)
n2, c2, _ = state("2 same day run twice")
assert (n2, c2) == (n1, c1), "a rerun must change nothing"

upsert(spark, batch(UPDATE), T, KEYS)
n3, c3, s3 = state("3 updated record")
assert n3 == 3 and s3["P2"] == "POSTED" and c3 != c2, "newer version must win"

upsert(spark, batch(STALE_LATE), T, KEYS)
n4, c4, s4 = state("4 stale late record")
assert (n4, c4) == (n3, c3) and s4["P1"] == "POSTED", "an older version must not overwrite a newer one"

upsert(spark, batch(NEW_LATE), T, KEYS)
n5, c5, s5 = state("5 new late record")
assert n5 == 4 and "P4" in s5, "a late record with a new key must be inserted"

for b in (NEW_LATE, STALE_LATE, UPDATE, DAY1, DAY1):          # replay everything, in a different order
    upsert(spark, batch(b), T, KEYS)
n6, c6, _ = state("6 full replay, other order")
assert (n6, c6) == (n5, c5), "replaying history in any order must give the same table"

spark.sql(f"DROP TABLE IF EXISTS {T}")
print("[demo] ALL CHECKS PASSED")
spark.stop()