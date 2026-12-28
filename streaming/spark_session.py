"""Shared Spark setup and storage paths for the streaming jobs."""

from pyspark.sql import SparkSession

# /data in the container is the project's data/ folder
BRONZE_TABLE = "/data/bronze/stock_prices"
BRONZE_CHECKPOINT = "/data/checkpoints/bronze_stock_prices"
SILVER_TABLE = "/data/silver/stock_prices"
SILVER_CHECKPOINT = "/data/checkpoints/silver_stock_prices"


def create_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
