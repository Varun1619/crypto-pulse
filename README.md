# crypto-pulse

A real-time BTC/USDT trade pipeline. Binance WebSocket → Kafka → DuckDB → Streamlit dashboard that refreshes every 2 seconds.

Built as a portfolio project to demonstrate end-to-end data engineering: ingestion, message brokering, analytical storage, and live visualisation — all running locally with a single command per component.

---

![dashboard preview](assets/dashboard-preview.png)

> **Live demo:** _URL added after Streamlit Cloud deploy_

---

## What it does

Every time a BTC/USDT trade is matched on Binance, the exchange pushes a JSON event over a public WebSocket (no API key needed). This project catches those events and:

1. Publishes each trade to a Kafka topic (`crypto-trades`)
2. Consumes from Kafka, converts the raw payload to a clean schema, and writes to DuckDB
3. Queries DuckDB every 2 seconds to render a live trading dashboard

The pipeline components are deliberately separate processes. If the consumer crashes, Kafka holds the messages until it restarts. If the dashboard restarts, nothing upstream is affected.

---

## Architecture

```mermaid
graph LR
    A["Binance WebSocket<br/>wss://stream.binance.com"] -->|trade event| B["producer.py"]
    B -->|JSON bytes| C[("Kafka<br/>crypto-trades")]
    C -->|poll| D["consumer.py"]
    D -->|INSERT| E[("DuckDB<br/>trades.duckdb")]
    E -->|read-only query| F["Streamlit dashboard<br/>localhost:8501"]
```

**Without Docker** (for local testing), `mock_pipeline.py` skips Kafka entirely and writes synthetic trades directly to DuckDB using a Gaussian random walk.

---

## Stack

| Layer | Tech | Why |
|---|---|---|
| Source | Binance public WebSocket | Free, unauthenticated, ~5-30 msg/sec |
| Broker | Apache Kafka (Docker) | Durable buffer between ingestion and storage; consumer can lag or restart without losing data |
| Storage | DuckDB | Columnar, embedded, no server — handles window functions and time-bucket aggregations fast |
| Dashboard | Streamlit + Plotly | Full Python, interactive charts, easy `st.rerun()` loop |
| Config | python-dotenv | All connection strings in `.env`, nothing hardcoded |

Kafka over Redis pub/sub: messages persist to disk and survive consumer restarts. DuckDB over SQLite: 10-100x faster on aggregation queries (GROUP BY, window functions) because of columnar storage.

---

## Getting started

### Option 1 — Full pipeline (requires Docker)

```bash
# Clone and install
git clone https://github.com/Varun1619/crypto-pulse.git
cd crypto-pulse
pip install -r requirements.txt
cp .env.example .env

# Start Kafka + Zookeeper
docker-compose up -d

# Wait ~15 seconds, then check both services show (healthy):
docker-compose ps

# Terminal 1 — ingest from Binance
python ingestion/producer.py

# Terminal 2 — write to DuckDB
python processing/consumer.py

# Terminal 3 — open the dashboard
streamlit run dashboard/app.py
```

Dashboard is at **http://localhost:8501**.

### Option 2 — No Docker (synthetic data)

If Docker isn't available, `mock_pipeline.py` generates realistic BTC price data using a Gaussian random walk and writes directly to DuckDB.

```bash
pip install -r requirements.txt
cp .env.example .env

# Terminal 1 — generate trades (~10/sec)
python mock_pipeline.py --fast

# Terminal 2 — dashboard
streamlit run dashboard/app.py
```

The `--fast` flag runs at 10 trades/sec. Omit it for 1 trade/sec. Use `--limit 200` to generate a fixed number and stop.

---

## Dashboard panels

The dashboard auto-refreshes every 2 seconds (configurable in the sidebar).

**Top row — 6 metric cards:**
- Last price with tick-over-tick delta (green/red)
- Session high and low vs. session open
- VWAP (volume-weighted average price) and the spread vs. current price
- Total BTC volume and trade count
- Buy pressure percentage (trades where the buyer was the market taker)

**Candlestick + volume chart:**
- OHLCV candles aggregated into configurable time buckets (5 s, 15 s, 30 s, or 2 min depending on the selected window)
- VWAP overlaid as a dotted line
- Volume bars below, coloured green or red based on candle direction

**Bottom row:**
- Buy/sell pressure gauge (Plotly indicator dial)
- Moving averages chart — MA-6, MA-12, MA-30 over raw price, computed with DuckDB window functions
- Live trades table — last 50 trades, rows tinted green (buy-initiated) or red (sell-initiated)

---

## Project layout

```
crypto-pulse/
  ingestion/
    producer.py        # Binance WebSocket → Kafka
  processing/
    consumer.py        # Kafka → DuckDB
  dashboard/
    app.py             # Streamlit live dashboard
  data/
    trades.duckdb      # created automatically, gitignored
  mock_pipeline.py     # Kafka-free synthetic pipeline for local dev
  validate.py          # offline smoke test (no Kafka or internet needed)
  docker-compose.yml   # Zookeeper + Kafka
  requirements.txt
  .env.example
  CLAUDE.md            # run order and conventions for contributors
  DEEP_DIVE.md         # detailed explanation of every component and design decision
```

---

## DuckDB schema

```sql
CREATE TABLE trades (
    symbol         VARCHAR,
    price          DOUBLE,
    quantity       DOUBLE,
    trade_time     TIMESTAMP,
    is_buyer_maker BOOLEAN
);
```

`is_buyer_maker = false` means the buyer was the market taker (buy-initiated trade). `= true` means the seller was the taker (sell-initiated).

---

## Configuration

All settings are in `.env`. Copy `.env.example` to get started.

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BROKER` | `localhost:9092` | Kafka bootstrap server |
| `KAFKA_TOPIC` | `crypto-trades` | Topic name |
| `DUCKDB_PATH` | `data/trades.duckdb` | Database file path |
| `BINANCE_WS_URL` | `wss://stream.binance.com:9443/ws/btcusdt@trade` | Binance trade stream |

---

## Smoke test (no dependencies needed)

```bash
python validate.py
```

Runs without Kafka or internet. Confirms the Binance message parsing logic and DuckDB writes work correctly.

---

## Extending the project

**More trading pairs:** Change `BINANCE_WS_URL` in `.env` to a combined stream:
```
wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade
```
Add a symbol filter to the sidebar and a `WHERE symbol = ?` clause to the dashboard queries.

**Cloud storage:** Add `warehouse/snowflake_loader.py` using `snowflake-connector-python` to bulk-load from DuckDB to Snowflake on a schedule.

**Scale-out processing:** Swap `consumer.py` for a Faust agent (`faust-streaming`) or a PySpark Structured Streaming job for stateful windowing and exactly-once semantics.

**Technical indicators:** DuckDB supports arbitrary window functions. Bollinger Bands, for example:
```sql
SELECT
    trade_time,
    avg(price) OVER w AS ma_20,
    avg(price) OVER w + 2 * stddev(price) OVER w AS upper_band,
    avg(price) OVER w - 2 * stddev(price) OVER w AS lower_band
FROM trades
WINDOW w AS (ORDER BY trade_time ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)
```

---

## Notes on Windows

DuckDB uses mandatory file locking on Windows. The writer (`consumer.py` or `mock_pipeline.py`) holds an exclusive lock for ~2ms per INSERT, then releases it. The dashboard retries up to 8 times with 150ms between attempts if it catches a lock conflict. On Linux/Mac this is a non-issue.

---

## Further reading

See [`DEEP_DIVE.md`](DEEP_DIVE.md) for a full walkthrough — every file explained line by line, the financial indicators defined with worked examples, the SQL queries annotated, and the Windows locking problem documented with its solution.
