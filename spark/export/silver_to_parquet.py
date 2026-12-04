"""Export the Silver tables that Gold needs as Parquet files in HDFS (/export/silver/<table>/).

First step of moving the lake to GCP: Parquet is what BigQuery and GCS read natively.
Run:  spark-submit spark/export/silver_to_parquet.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from spark.silver.common import NS, get_spark  # noqa: E402

TABLES = ["accounts", "statements", "payments", "payments_logical", "financing_plans"]
OUT = "hdfs://namenode:8020/export/silver"


def main():
    spark = get_spark("export-silver-parquet")
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    total = 0
    for table in TABLES:
        df = spark.table(f"{NS}.{table}")
        rows = df.count()
        df.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/{table}")
        total += rows
        print(f"[export] {table}: {rows} rows -> {OUT}/{table}")
    print(f"[export] done: {len(TABLES)} tables, {total} rows")


if __name__ == "__main__":
    main()
