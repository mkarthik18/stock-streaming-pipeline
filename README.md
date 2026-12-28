# Stock Streaming Pipeline

Real-time stock price streaming pipeline built with Python, Kafka, Spark Structured Streaming, Delta Lake, and Streamlit.

## Architecture

```
Yahoo Finance API → Python Producer → Kafka → Spark Streaming → Delta Lake (Bronze/Silver/Gold) → Dashboard
```

## Quick Start

### 1. Install dependencies
```bash
pip install -r requirements.txt
```

### 2. Set up Kafka

**Kafka in Docker (default)**

Open Docker Desktop, then:
```bash
cd infra
docker compose up -d
```

**Simulated broker (no Docker needed)**

Set `bootstrap_servers: "simulated"` in `config/settings.yaml`, then keep this
running in its own terminal. Messages are lost when it stops.
```bash
cd producer
python local_broker.py
```

**Confluent Cloud (no Docker needed)**

1. Create a cluster, a `raw-stock-prices` topic and an API key.
2. Switch to the Confluent Cloud settings in `config/settings.yaml`.
3. Put the key in a `.env` file in the project root (ignored by git):
   ```
   KAFKA_API_KEY=your-key
   KAFKA_API_SECRET=your-secret
   ```

### 3. Test data pull (no Kafka needed)
```bash
cd producer
python test_producer.py
```

### 4. Run the producer
```bash
cd producer
python kafka_producer.py
```

### 5. View messages
- Any setup: run `python kafka_consumer.py` from the `producer` folder.
- Confluent Cloud: open the topic's messages in the Confluent website.
- Local Kafka: open http://localhost:8080 in your browser.

## Project Structure

```
stock-streaming-pipeline/
├── producer/          # Kafka producer (pulls stock prices)
├── streaming/         # Spark Structured Streaming jobs (coming next)
├── dashboard/         # Streamlit dashboard (coming soon)
├── config/            # YAML configuration
├── infra/             # Docker Compose for local Kafka
└── tests/             # Unit tests
```

## Configuration

Edit `config/settings.yaml` to:
- Add/remove stock tickers
- Change poll interval
- Switch between local Kafka and Confluent Cloud
