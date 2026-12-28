"""
Gold job: builds the tables the dashboard will read.

- latest_prices: newest price per stock, with its daily change
- candles_1m, candles_1d, candles_1w: open, high, low, close and volume

When new Silver quotes arrive, it rebuilds the candles for the affected days.

Started by pipeline.py.
"""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from gold_rules import (
    day_candles, latest_prices, minute_candles, trade_date, trading_quotes, week_candles,
)
from spark_session import (
    GOLD_CHECKPOINT, GOLD_DAY, GOLD_LATEST, GOLD_MINUTE, GOLD_WEEK, SILVER_TABLE,
)


def replace_days(candles: DataFrame, path: str, days: str):
    """Replace only the given days, leaving the rest of the table alone."""
    (
        candles.coalesce(1).write.format("delta").mode("overwrite")
        .option("replaceWhere", f"trade_date IN ({days})")
        .save(path)
    )


def save_batch(batch: DataFrame, batch_id: int):
    """Refresh Gold for the days in this batch. Safe to run twice."""
    spark = batch.sparkSession
    dates = [row[0] for row in batch.select(trade_date().alias("d")).distinct().collect()]
    if not dates:
        return
    days = ", ".join(f"DATE'{d}'" for d in dates)

    silver = spark.read.format("delta").load(SILVER_TABLE)
    # A range on pulled_at lets Delta skip files from other days
    quotes = trading_quotes(
        silver.where(
            f"pulled_at >= DATE'{min(dates)}' - INTERVAL 1 DAY "
            f"AND pulled_at < DATE'{max(dates)}' + INTERVAL 1 DAY"
        ).where(trade_date().isin(dates))
    ).cache()
    replace_days(minute_candles(quotes), GOLD_MINUTE, days)
    replace_days(day_candles(quotes), GOLD_DAY, days)
    quotes.unpersist()

    all_days = spark.read.format("delta").load(GOLD_DAY)
    week_candles(all_days).coalesce(1).write.format("delta").mode("overwrite").save(GOLD_WEEK)

    newest = latest_prices(batch)
    if not Path(GOLD_LATEST, "_delta_log").exists():
        newest.limit(0).write.format("delta").save(GOLD_LATEST)
    newest.createOrReplaceTempView("newest")
    spark.sql(f"""
        MERGE INTO delta.`{GOLD_LATEST}` AS gold
        USING newest
        ON gold.ticker = newest.ticker
        WHEN MATCHED AND newest.pulled_at > gold.pulled_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def start_gold(spark: SparkSession):
    print("Refreshing the Gold tables", flush=True)
    return (
        spark.readStream.format("delta")
        .load(SILVER_TABLE)
        .writeStream.foreachBatch(save_batch)
        .queryName("gold")
        .option("checkpointLocation", GOLD_CHECKPOINT)
        .trigger(processingTime="30 seconds")
        .start()
    )
