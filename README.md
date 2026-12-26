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

### 2. Start Kafka locally
```bash
cd infra
docker-compose up -d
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

### 5. View messages in Kafka UI
Open http://localhost:8080 in your browser.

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
