"""
Stock Price Kafka Producer
--------------------------
Pulls live stock prices using yfinance and pushes them to a Kafka topic.

Usage:
    python kafka_producer.py
    python kafka_producer.py --config ../config/settings.yaml
"""

import json
import os
import socket
import time
import logging
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import yaml
import yfinance as yf
from confluent_kafka import Producer
from dotenv import load_dotenv

# --- Logging setup ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-5s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stock-producer")

# Max seconds to wait for Kafka to confirm delivery before moving on
FLUSH_TIMEOUT = 10

# local_broker.py saves its address here while it is running
LOCAL_BROKER_FILE = Path(__file__).parent.parent / ".local_broker"


def load_config(config_path: str = None) -> dict:
    """Load settings from YAML config file."""
    if config_path is None:
        config_path = Path(__file__).parent.parent / "config" / "settings.yaml"

    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def find_local_broker() -> str:
    """Return the address of the running local_broker.py, or exit if it's down."""
    try:
        address = LOCAL_BROKER_FILE.read_text().strip()
        host, port = address.rsplit(":", 1)
        socket.create_connection((host, int(port)), timeout=2).close()
        return address
    except (OSError, ValueError):
        raise SystemExit(
            "The simulated broker isn't running. "
            "Start it in another terminal: python local_broker.py"
        )


def build_client_config(kafka_config: dict) -> dict:
    """Build the connection settings shared by the producer and consumer."""
    servers = kafka_config["bootstrap_servers"]
    if servers == "simulated":
        servers = find_local_broker()

    client_config = {"bootstrap.servers": servers}

    # Add Confluent Cloud auth if present
    if kafka_config.get("security_protocol"):
        # Credentials come from the environment or .env, never settings.yaml
        load_dotenv(Path(__file__).parent.parent / ".env")
        api_key = os.getenv("KAFKA_API_KEY")
        api_secret = os.getenv("KAFKA_API_SECRET")
        if not api_key or not api_secret:
            raise SystemExit(
                "Set KAFKA_API_KEY and KAFKA_API_SECRET in the project's .env file."
            )

        client_config.update({
            "security.protocol": kafka_config["security_protocol"],
            "sasl.mechanisms": kafka_config["sasl_mechanism"],
            "sasl.username": api_key,
            "sasl.password": api_secret,
        })

    return client_config


def create_kafka_producer(kafka_config: dict) -> Producer:
    """Create and return a Kafka producer."""
    return Producer(build_client_config(kafka_config))


def delivery_callback(err, msg, stats: Counter):
    """Called once per message with its delivery result; tallies it in stats."""
    if err is not None:
        stats["failed"] += 1
        logger.error(f"Message delivery failed: {err}")
    else:
        stats["delivered"] += 1
        logger.debug(f"Delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")


def fetch_stock_prices(tickers: list[str]) -> list[dict]:
    """
    Fetch current stock prices for the given tickers.
    Returns a list of price records.
    """
    records = []
    pull_time = datetime.now(timezone.utc).isoformat()

    for ticker in tickers:
        try:
            stock = yf.Ticker(ticker)
            info = stock.fast_info

            record = {
                "ticker": ticker,
                "price": round(float(info.last_price), 4),
                "previous_close": round(float(info.previous_close), 4),
                "open": round(float(info.open), 4),
                "day_high": round(float(info.day_high), 4),
                "day_low": round(float(info.day_low), 4),
                "volume": int(info.last_volume),
                "market_cap": int(info.market_cap) if info.market_cap else None,
                "currency": info.currency,
                "pulled_at_utc": pull_time,
                "source": "yfinance",
            }
            records.append(record)
            symbol = "₹" if record["currency"] == "INR" else "$"
            logger.info(f"{ticker}: {symbol}{record['price']}")

        except Exception as e:
            logger.warning(f"Failed to fetch {ticker}: {e}")

    return records


def run_producer(config: dict):
    """Main loop — fetch prices and push to Kafka on a schedule."""
    tickers = config["tickers"]
    poll_interval = config["poll_interval"]
    topic = config["kafka"]["topic"]

    producer = create_kafka_producer(config["kafka"])
    stats = Counter()

    def on_delivery(err, msg):
        delivery_callback(err, msg, stats)

    logger.info(f"Starting producer for {len(tickers)} tickers")
    logger.info(f"Kafka topic: {topic}")
    logger.info(f"Poll interval: {poll_interval}s")
    logger.info("-" * 50)

    try:
        while True:
            records = fetch_stock_prices(tickers)
            stats.clear()

            for record in records:
                # Use ticker as the Kafka message key
                # This ensures all messages for AAPL go to the same partition
                producer.produce(
                    topic=topic,
                    key=record["ticker"],
                    value=json.dumps(record),
                    callback=on_delivery,
                )

            # Wait for delivery. Anything still queued keeps retrying in the
            # background, so later cycles may count messages from earlier ones.
            queued = producer.flush(FLUSH_TIMEOUT)

            level = logging.WARNING if stats["failed"] or queued else logging.INFO
            logger.log(
                level,
                f"Delivered {stats['delivered']}, failed {stats['failed']}, "
                f"still queued {queued} → waiting {poll_interval}s\n",
            )
            time.sleep(poll_interval)

    except KeyboardInterrupt:
        logger.info("Stopping producer (Ctrl+C)")
    finally:
        undelivered = producer.flush(FLUSH_TIMEOUT)
        if undelivered:
            logger.warning(f"Producer stopped with {undelivered} undelivered messages.")
        else:
            logger.info("Producer stopped cleanly.")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Stock Price Kafka Producer")
    parser.add_argument("--config", type=str, help="Path to settings.yaml")
    args = parser.parse_args()

    config = load_config(args.config)
    run_producer(config)
