"""
Test script — Run this BEFORE Kafka to make sure stock data is coming through.
No Kafka needed. Just pulls prices and prints them.

Usage:
    python test_producer.py
"""

import json
from kafka_producer import load_config, fetch_stock_prices


def main():
    config = load_config()
    tickers = config["tickers"]

    print(f"Testing with tickers: {tickers}\n")

    records = fetch_stock_prices(tickers)

    print(f"\n{'='*60}")
    print(f"Got {len(records)} records:\n")

    for record in records:
        print(json.dumps(record, indent=2))
        print()


if __name__ == "__main__":
    main()
