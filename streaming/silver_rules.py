"""Rules for turning raw Bronze messages into clean Silver quotes."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json, isnan, lit, when

QUOTE_SCHEMA = """
    ticker STRING, price DOUBLE, previous_close DOUBLE, open DOUBLE,
    day_high DOUBLE, day_low DOUBLE, volume BIGINT, market_cap BIGINT,
    currency STRING, pulled_at_utc TIMESTAMP
"""

# Two readings with all of these equal are the same quote pulled twice,
# which happens whenever the market is closed. Volume grows with every trade,
# so a new trade at the same price still counts as a new quote.
QUOTE_COLUMNS = [
    "ticker", "price", "previous_close", "open", "day_high", "day_low", "volume",
]


def parse_quotes(bronze: DataFrame) -> DataFrame:
    """Parse the raw JSON and add reject_reason (null when the row is good)."""

    def bad_price(name):
        return col(name).isNull() | isnan(name) | (col(name) <= 0)

    return (
        bronze.withColumn("quote", from_json("raw_json", QUOTE_SCHEMA))
        .select(
            "quote.*",
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
        )
        .withColumnRenamed("pulled_at_utc", "pulled_at")
        .withColumn(
            "reject_reason",
            when(col("ticker").isNull(), lit("unreadable JSON or no ticker"))
            .when(col("pulled_at").isNull(), lit("missing time"))
            .when(bad_price("price"), lit("bad price"))
            .when(
                bad_price("previous_close") | bad_price("open")
                | bad_price("day_high") | bad_price("day_low"),
                lit("bad open, high, low or previous close"),
            )
            .when(col("day_high") < col("day_low"), lit("high below low"))
            .when(col("volume").isNull() | (col("volume") < 0), lit("bad volume"))
            .when(col("currency").isNull(), lit("missing currency")),
        )
    )
