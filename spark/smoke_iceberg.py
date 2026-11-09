from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("iceberg-smoke").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS credit.silver")
spark.sql("CREATE TABLE IF NOT EXISTS credit.silver.smoke (id INT, note STRING) USING iceberg")
spark.sql("INSERT INTO credit.silver.smoke VALUES (1, 'hello'), (2, 'iceberg')")
spark.sql("SELECT * FROM credit.silver.smoke").show()
spark.sql("SELECT snapshot_id, operation FROM credit.silver.smoke.snapshots").show()
spark.stop()
