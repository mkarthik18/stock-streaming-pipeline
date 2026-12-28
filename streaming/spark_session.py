"""Shared Spark setup and storage paths for the streaming jobs."""

from pyspark.sql import SparkSession

# /data in the container is the project's data/ folder
BRONZE_TABLE = "/data/bronze/stock_prices"
BRONZE_CHECKPOINT = "/data/checkpoints/bronze_stock_prices"
SILVER_TABLE = "/data/silver/stock_prices"
SILVER_CHECKPOINT = "/data/checkpoints/silver_stock_prices"
GOLD_LATEST = "/data/gold/latest_prices"
GOLD_MINUTE = "/data/gold/candles_1m"
GOLD_DAY = "/data/gold/candles_1d"
GOLD_WEEK = "/data/gold/candles_1w"
GOLD_CHECKPOINT = "/data/checkpoints/gold_stock_prices"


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
        # The tables are small, so the default of 200 is wasteful
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
