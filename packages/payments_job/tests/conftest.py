import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """One small local SparkSession for the whole test run.

    fs.defaultFS is set to the local filesystem so plain paths in tests are local files,
    even in our Docker image where Spark's default filesystem is HDFS.
    """
    s = (SparkSession.builder.master("local[1]").appName("payments-job-tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.hadoop.fs.defaultFS", "file:///")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()
