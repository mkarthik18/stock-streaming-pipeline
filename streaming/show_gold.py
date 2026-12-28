"""
Prints the Gold tables. Candle times are shown in Indian time.

Usage (from the infra folder):
    docker compose exec spark spark-submit /app/show_gold.py
"""

from pyspark.sql.functions import col, date_format, from_utc_timestamp

from gold_rules import MARKET_TZ
from spark_session import GOLD_DAY, GOLD_LATEST, GOLD_MINUTE, GOLD_WEEK, create_spark


def main():
    spark = create_spark("show-gold")
    spark.sparkContext.setLogLevel("ERROR")

    def table(path):
        return spark.read.format("delta").load(path)

    def india(name, pattern="yyyy-MM-dd HH:mm"):
        return date_format(from_utc_timestamp(name, MARKET_TZ), pattern).alias(name)

    print("\nLatest prices:")
    table(GOLD_LATEST).orderBy("ticker").select(
        "ticker", "price", "previous_close", "change", "change_pct", india("pulled_at"),
    ).show(50, truncate=False)

    print("Newest 10 one-minute candles:")
    table(GOLD_MINUTE).orderBy(col("candle_start").desc(), "ticker").select(
        "ticker", india("candle_start"), "open", "high", "low", "close", "volume", "quotes",
    ).show(10, truncate=False)

    print("Newest 10 daily candles:")
    table(GOLD_DAY).orderBy(col("trade_date").desc(), "ticker").select(
        "ticker", "trade_date", "open", "high", "low", "close", "volume",
    ).show(10, truncate=False)

    print("Newest 10 weekly candles:")
    table(GOLD_WEEK).orderBy(col("week_start").desc(), "ticker").show(10, truncate=False)


if __name__ == "__main__":
    main()
