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
`docker compose up -d` also starts a Spark job that refreshes these tables in `data/`
every 30 seconds:

| Layer | Tables | Contents |
|---|---|---|
| Bronze | `stock_prices` | Every Kafka message, unchanged |
| Silver | `stock_prices` | Typed columns, without bad records or repeated quotes |
| Gold | `latest_prices` | Newest price per stock and its daily change |
| Gold | `candles_1m`, `candles_1d`, `candles_1w` | Open, high, low, close and volume |

```bash
cd infra
docker compose exec spark spark-submit /app/show_bronze.py
docker compose exec spark spark-submit /app/show_silver.py
docker compose exec spark spark-submit /app/show_gold.py
```

Candles only cover times when the producer was running. Daily candles use Yahoo's own
day figures, so they are complete if it was running at the market close.

### 7. Open the dashboard (Docker setup only)
Open http://localhost:8501 for live prices and minute, daily and weekly candles.
It refreshes every 15 seconds.

### Starting over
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
├── streaming/         # Spark Structured Streaming jobs
├── dashboard/         # Streamlit dashboard
├── config/            # YAML configuration
├── infra/             # Docker Compose for Kafka, Spark and the dashboard
├── data/              # Delta Lake tables (created by Spark, ignored by git)
└── tests/             # Unit tests
```

## Configuration

Edit `config/settings.yaml` to:
- Add/remove stock tickers
- Change poll interval
- Switch between local Kafka and Confluent Cloud
