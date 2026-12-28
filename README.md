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

### 6. Check the Delta Lake tables (Docker setup only)
`docker compose up -d` also starts two Spark jobs that run every 30 seconds:

- `spark-bronze` saves every Kafka message, unchanged, to `data/bronze/stock_prices`.
- `spark-silver` turns those into typed columns in `data/silver/stock_prices`,
  leaving out bad records and repeats of the same quote.

```bash
cd infra
docker compose exec spark-bronze spark-submit /app/show_bronze.py
docker compose exec spark-silver spark-submit /app/show_silver.py
```

To start over, delete the Kafka messages and the `data/` folder together. Spark
remembers its position in Kafka, so clearing only one of them breaks the job:
```bash
cd infra
docker compose down -v
rm -rf ../data
```

## Project Structure

```
stock-streaming-pipeline/
├── producer/          # Kafka producer (pulls stock prices)
├── streaming/         # Spark Structured Streaming jobs (Bronze and Silver done)
├── dashboard/         # Streamlit dashboard (coming soon)
├── config/            # YAML configuration
├── infra/             # Docker Compose for Kafka and Spark
├── data/              # Delta Lake tables (created by Spark, ignored by git)
└── tests/             # Unit tests
```

## Configuration

Edit `config/settings.yaml` to:
- Add/remove stock tickers
- Change poll interval
- Switch between local Kafka and Confluent Cloud
