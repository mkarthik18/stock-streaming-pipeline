"""
Prints a summary of the Silver table and what was left out of it.

Usage (from the infra folder):
    docker compose exec spark-silver spark-submit /app/show_silver.py
"""

from pyspark.sql.functions import col

from silver_rules import QUOTE_COLUMNS, parse_quotes
from spark_session import BRONZE_TABLE, SILVER_TABLE, create_spark


def main():
    spark = create_spark("show-silver")
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.shuffle.partitions", "2")

    parsed = parse_quotes(spark.read.format("delta").load(BRONZE_TABLE)).cache()
    silver = spark.read.format("delta").load(SILVER_TABLE).cache()

    total = parsed.count()
    rejected = parsed.where(col("reject_reason").isNotNull())
    bad = rejected.count()
    expected = (
        parsed.where(col("reject_reason").isNull())
        .select(*QUOTE_COLUMNS).distinct().count()
    )
    saved = silver.count()

    print(f"\nBronze rows:      {total}")
    print(f"Bad records:      {bad}")
    print(f"Repeated quotes:  {total - bad - expected}")
    print(f"Expected Silver:  {expected}")
    print(f"Actual Silver:    {saved}", end="  ")
    print("OK\n" if saved == expected else "(differs: Silver may still be catching up)\n")

    if bad:
        print("Why records were rejected:")
        rejected.groupBy("reject_reason").count().show(truncate=False)

    print("Quotes per stock:")
    silver.groupBy("ticker").count().orderBy("ticker").show(truncate=False)

    print("Latest 10 quotes:")
    (
        silver.orderBy(col("pulled_at").desc(), "ticker")
        .select("ticker", "price", "day_high", "day_low", "volume", "currency", "pulled_at")
        .show(10, truncate=False)
    )


if __name__ == "__main__":
    main()
