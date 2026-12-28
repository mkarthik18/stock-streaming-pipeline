"""
Silver job: turns raw Bronze messages into clean, typed stock quotes.

- Parses the JSON into proper columns
- Skips bad records (they stay in Bronze; show_silver.py counts them)
- Keeps the first copy of a quote and skips later repeats

Started by pipeline.py.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import col, current_timestamp, row_number

from silver_rules import QUOTE_COLUMNS, parse_quotes
from spark_session import BRONZE_TABLE, SILVER_CHECKPOINT, SILVER_TABLE


def create_silver_table(spark: SparkSession):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS delta.`{SILVER_TABLE}` (
            ticker STRING, price DOUBLE, previous_close DOUBLE, open DOUBLE,
            day_high DOUBLE, day_low DOUBLE, volume BIGINT, market_cap BIGINT,
            currency STRING, pulled_at TIMESTAMP,
            kafka_partition INT, kafka_offset BIGINT, processed_at TIMESTAMP
        ) USING DELTA
    """)


def save_batch(batch: DataFrame, batch_id: int):
    """Add the new quotes in this batch. Safe to run twice on the same batch."""
    first_copy = Window.partitionBy(*QUOTE_COLUMNS).orderBy("pulled_at", "kafka_offset")
    quotes = (
        parse_quotes(batch)
        .where(col("reject_reason").isNull())
        .withColumn("copy", row_number().over(first_copy))
        .where(col("copy") == 1)
        .drop("copy", "reject_reason")
        .withColumn("processed_at", current_timestamp())
    )

    quotes.createOrReplaceTempView("new_quotes")
    same_quote = " AND ".join(f"silver.{c} = new.{c}" for c in QUOTE_COLUMNS)
    batch.sparkSession.sql(f"""
        MERGE INTO delta.`{SILVER_TABLE}` AS silver
        USING new_quotes AS new
        ON {same_quote}
        WHEN NOT MATCHED THEN INSERT *
    """)


def start_silver(spark: SparkSession):
    create_silver_table(spark)
    print(f"Streaming {BRONZE_TABLE} into {SILVER_TABLE}", flush=True)
    return (
        spark.readStream.format("delta")
        .load(BRONZE_TABLE)
        .writeStream.foreachBatch(save_batch)
        .queryName("silver")
        .option("checkpointLocation", SILVER_CHECKPOINT)
        .trigger(processingTime="30 seconds")
        .start()
    )
