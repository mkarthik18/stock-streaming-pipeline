"""
Reads stock prices from the Kafka topic and prints them.

Usage:
    python kafka_consumer.py
"""

import json

from confluent_kafka import Consumer

from kafka_producer import build_client_config, load_config


def main():
    kafka_config = load_config()["kafka"]

    consumer = Consumer({
        **build_client_config(kafka_config),
        # Kafka remembers how far each group has read
        "group.id": "price-printer",
        # A new group starts from the oldest message
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([kafka_config["topic"]])
    print(f"Waiting for messages on {kafka_config['topic']} (Ctrl+C to stop)")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            record = json.loads(msg.value())
            print(
                f"{record['pulled_at_utc'][:19]} | {record['ticker']:<14} | "
                f"{record['price']:>10} {record['currency']} | "
                f"partition {msg.partition()}, offset {msg.offset()}"
            )
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
