"""
Bronze job: copies every Kafka message into a Delta Lake table, unchanged.

The JSON is kept as raw text, so nothing is lost if its format changes later.
Parsing and cleaning belong in the Silver step.

Runs as the spark-bronze service in infra/docker-compose.yml.
"""

import os

from pyspark.sql.functions import col, current_timestamp

from spark_session import BRONZE_CHECKPOINT, BRONZE_TABLE, create_spark

KAFKA_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = os.environ["KAFKA_TOPIC"]


def main():
    spark = create_spark("bronze-stock-prices")

    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", TOPIC)
        # Only used on the first run; after that the checkpoint decides
        .option("startingOffsets", "earliest")
        .load()
    )

    bronze = messages.select(
        col("key").cast("string").alias("ticker"),
        col("value").cast("string").alias("raw_json"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingested_at"),
    )

    query = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        # Remembers which offsets are saved, so restarts don't skip or repeat any
        .option("checkpointLocation", BRONZE_CHECKPOINT)
        .trigger(processingTime="30 seconds")
        .start(BRONZE_TABLE)
    )
    print(f"Streaming {TOPIC} into {BRONZE_TABLE} every 30 seconds", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
