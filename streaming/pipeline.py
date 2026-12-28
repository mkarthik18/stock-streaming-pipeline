"""
Runs the Bronze, Silver and Gold streams together in one Spark engine.

Sharing one engine uses far less memory than a container per stream. If any
stream fails, the whole job stops and Docker restarts it; each stream then
carries on from its own checkpoint.

Runs as the spark service in infra/docker-compose.yml.
"""

import time
from pathlib import Path

from bronze_stream import start_bronze
from gold_stream import start_gold
from silver_stream import start_silver
from spark_session import BRONZE_TABLE, create_spark


def wait_for_bronze(bronze):
    """On a first run, the Bronze table appears after its first batch."""
    while not any(Path(BRONZE_TABLE, "_delta_log").glob("*.json")):
        if not bronze.isActive:
            bronze.awaitTermination()  # raises the error that stopped it
        time.sleep(2)


def main():
    spark = create_spark("stock-pipeline")
    bronze = start_bronze(spark)
    wait_for_bronze(bronze)
    start_silver(spark)
    start_gold(spark)
    print("All streams running, refreshing every 30 seconds", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
