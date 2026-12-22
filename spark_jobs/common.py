"""Shared SparkSession factory and HDFS path constants for Bronze -> Silver ETL."""

from pyspark.sql import SparkSession

HDFS_BASE = "/user/root/natural_resources"
BRONZE_BASE = f"{HDFS_BASE}/bronze"
SILVER_BASE = f"{HDFS_BASE}/silver"
GOLD_BASE = f"{HDFS_BASE}/gold"


def build_spark(app_name: str) -> SparkSession:
    """Create a SparkSession tuned for the 3-node elmendili Hadoop cluster."""
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
