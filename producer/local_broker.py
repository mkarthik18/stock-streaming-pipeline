"""
Simulated Kafka broker for local learning (no Docker, Java or admin rights).

It uses the test broker built into confluent-kafka. Messages live in memory
and are lost when this script stops. Not for production use.

Usage (keep it running in its own terminal):
    python local_broker.py
"""

import signal
import time

from confluent_kafka import Producer

from kafka_producer import LOCAL_BROKER_FILE, load_config


def main():
    topic = load_config()["kafka"]["topic"]

    # The broker lives inside this client, so it runs as long as the script does
    host = Producer({
        "bootstrap.servers": "unused",
        "test.mock.num.brokers": 1,
        "log_level": 3,
    })

    # Asking about the topic also creates it
    broker = next(iter(host.list_topics(topic, timeout=10).brokers.values()))
    address = f"{broker.host}:{broker.port}"

    # Closing the terminal should clean up in the same way as Ctrl+C
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    signal.signal(signal.SIGHUP, signal.default_int_handler)

    try:
        # The port changes on every run, so save it for the other scripts
        LOCAL_BROKER_FILE.write_text(address)
        print(f"Simulated broker running at {address} (topic: {topic})")
        print("Press Ctrl+C to stop. All messages will be lost.")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nBroker stopped.")
    finally:
        LOCAL_BROKER_FILE.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
