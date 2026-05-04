# Crypto Pulse — Dev Guide

## Run Order

```bash
# 1. Start Kafka + Zookeeper
docker-compose up -d

# 2. Install Python deps (once)
pip install -r requirements.txt

# 3. Start the Binance → Kafka producer (Terminal 1)
python ingestion/producer.py

# 4. Start the Kafka → DuckDB consumer (Terminal 2)
python processing/consumer.py

# 5. Launch the live dashboard (Terminal 3)
streamlit run dashboard/app.py
```

Dashboard is available at http://localhost:8501.

## Project Layout

```
crypto-pulse/
  ingestion/producer.py     # Binance WebSocket → Kafka
  processing/consumer.py    # Kafka → DuckDB writer
  dashboard/app.py          # Streamlit live dashboard
  warehouse/                # Reserved for Snowflake loader
  data/trades.duckdb        # Auto-created by consumer
  docker-compose.yml        # Zookeeper + Kafka broker
  .env                      # Runtime config (copy from .env.example)
  requirements.txt
```

## Config (.env)

| Variable         | Default                                               | Purpose                      |
|------------------|-------------------------------------------------------|------------------------------|
| `KAFKA_BROKER`   | `localhost:9092`                                      | Kafka bootstrap server       |
| `KAFKA_TOPIC`    | `crypto-trades`                                       | Kafka topic name             |
| `DUCKDB_PATH`    | `data/trades.duckdb`                                  | DuckDB database file         |
| `BINANCE_WS_URL` | `wss://stream.binance.com:9443/ws/btcusdt@trade`      | Binance public WebSocket     |

## DuckDB Schema

```sql
CREATE TABLE trades (
    symbol         VARCHAR,
    price          DOUBLE,
    quantity       DOUBLE,
    trade_time     TIMESTAMP,
    is_buyer_maker BOOLEAN
);
```

## Conventions

- All config via `.env` / `python-dotenv` — no hardcoded values
- `snake_case` for all identifiers, file names, and DB columns
- DuckDB is single-writer: run only one `consumer.py` at a time
- Dashboard opens a read-only DuckDB connection — safe to run concurrently

## Stopping Everything

```bash
# Stop Python processes with Ctrl+C in each terminal
docker-compose down          # stop and remove containers
docker-compose down -v       # also remove volumes
```
