"""Run one SQL statement against the credit catalog and print the result.
Usage: spark-submit spark/sql.py "SELECT ..."
"""
import sys
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("sql")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sql(sys.argv[1]).show(50, False)
spark.stop()
