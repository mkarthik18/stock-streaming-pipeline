"""Rules for turning Silver quotes into latest prices and candles."""

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    coalesce, col, count, date_format, date_trunc, dayofweek, from_utc_timestamp,
    greatest, lag, last, lit, max, max_by, min, min_by, round, sum, to_date, when,
)

# NSE trading hours, in Indian time
MARKET_TZ = "Asia/Kolkata"
MARKET_OPEN = "09:15"
MARKET_CLOSE = "15:30"

# If quotes are further apart than this, the producer was probably off
MAX_GAP_SECONDS = 90


def trade_date(pulled_at="pulled_at"):
    """The date in India when a quote was pulled."""
    return to_date(from_utc_timestamp(pulled_at, MARKET_TZ))


def trading_quotes(silver: DataFrame) -> DataFrame:
    """
    Keep only quotes that belong to the day they were pulled on.

    Outside trading hours Yahoo repeats the previous session's figures, which
    would otherwise create candles for days when the market was closed.
    """
    local_time = date_format(from_utc_timestamp("pulled_at", MARKET_TZ), "HH:mm")
    day = Window.partitionBy("ticker", "trade_date")
    whole_day = day.orderBy("pulled_at", "kafka_offset").rowsBetween(
        Window.unboundedPreceding, Window.unboundedFollowing
    )

    return (
        silver.withColumn("trade_date", trade_date())
        .withColumn("local_time", local_time)
        .where(~dayofweek("trade_date").isin(1, 7))  # Sunday, Saturday
        .where(col("local_time") >= MARKET_OPEN)
        # Yahoo can lag after the open. Yesterday's figures have a different
        # open or previous close from the day's final quote, so drop those.
        .withColumn("day_open", last("open").over(whole_day))
        .withColumn("day_previous_close", last("previous_close").over(whole_day))
        .where(
            (col("open") == col("day_open"))
            & (col("previous_close") == col("day_previous_close"))
        )
        # On a holiday the volume never moves
        .withColumn("traded", max("volume").over(day) > min("volume").over(day))
        .where("traded")
        .drop("day_open", "day_previous_close", "traded")
    )


def minute_candles(quotes: DataFrame) -> DataFrame:
    """1-minute candles, built from the prices we saw in each minute."""
    previous = Window.partitionBy("ticker", "trade_date").orderBy(
        "pulled_at", "kafka_offset"
    )
    gap = col("pulled_at").cast("double") - lag("pulled_at").over(previous).cast("double")
    # Yahoo's volume is a running total for the day, so trades between two
    # quotes are the difference. After a gap we can't tell which minute the
    # trades belong to, so they are left out.
    traded = when(
        gap <= MAX_GAP_SECONDS,
        greatest(col("volume") - lag("volume").over(previous), lit(0)),
    )

    return (
        quotes.withColumn("traded", coalesce(traded, lit(0)))
        .where(col("local_time") <= MARKET_CLOSE)
        .groupBy(
            "ticker", "trade_date", date_trunc("minute", "pulled_at").alias("candle_start")
        )
        .agg(
            min_by("price", "pulled_at").alias("open"),
            max("price").alias("high"),
            min("price").alias("low"),
            max_by("price", "pulled_at").alias("close"),
            sum("traded").alias("volume"),
            count("*").alias("quotes"),
        )
    )


def day_candles(quotes: DataFrame) -> DataFrame:
    """
    Daily candles from Yahoo's own day figures.

    These cover the whole session, even if the producer ran for only part of it.
    """
    return quotes.groupBy("ticker", "trade_date").agg(
        max_by("open", "pulled_at").alias("open"),
        max("day_high").alias("high"),
        min("day_low").alias("low"),
        max_by("price", "pulled_at").alias("close"),
        max("volume").alias("volume"),
        max_by("previous_close", "pulled_at").alias("previous_close"),
        max("pulled_at").alias("last_quote_at"),
    )


def week_candles(days: DataFrame) -> DataFrame:
    """Weekly candles rolled up from daily ones. Weeks start on Monday."""
    return days.groupBy(
        "ticker", to_date(date_trunc("week", "trade_date")).alias("week_start")
    ).agg(
        min_by("open", "trade_date").alias("open"),
        max("high").alias("high"),
        min("low").alias("low"),
        max_by("close", "trade_date").alias("close"),
        sum("volume").alias("volume"),
        count("*").alias("days"),
    )


def latest_prices(silver: DataFrame) -> DataFrame:
    """The newest quote per stock, with its change since the previous close."""
    change = col("price") - col("previous_close")
    newest = silver.groupBy("ticker").agg(
        *[
            max_by(name, "pulled_at").alias(name)
            for name in ["price", "previous_close", "day_high", "day_low", "volume", "currency"]
        ],
        max("pulled_at").alias("pulled_at"),
    )
    return newest.withColumn("change", round(change, 4)).withColumn(
        "change_pct", round(change / col("previous_close") * 100, 2)
    )
