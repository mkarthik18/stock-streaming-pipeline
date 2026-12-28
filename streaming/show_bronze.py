"""
Prints a summary of the Bronze table.

Usage (from the infra folder):
    docker compose exec spark-bronze spark-submit /app/show_bronze.py
"""

from pyspark.sql.functions import col, get_json_object

from spark_session import BRONZE_TABLE, create_spark


def main():
    spark = create_spark("show-bronze")
    spark.sparkContext.setLogLevel("ERROR")
    bronze = spark.read.format("delta").load(BRONZE_TABLE)

    total = bronze.count()
    unique = bronze.select("topic", "partition", "offset").distinct().count()
    print(f"\nRows: {total}  Duplicates: {total - unique}\n")

    print("Rows per stock:")
    bronze.groupBy("ticker").count().orderBy("ticker").show(truncate=False)

    print("Latest 10 messages:")
    (
        bronze.orderBy(col("kafka_timestamp").desc(), col("offset").desc())
        .select(
            "offset",
            "ticker",
            get_json_object("raw_json", "$.price").alias("price"),
            "kafka_timestamp",
            "ingested_at",
        )
        .show(10, truncate=False)
    )


if __name__ == "__main__":
    main()
