# Crypto Pulse — Complete Deep Dive

> Everything about this project explained from scratch: what it does, why it's built this way,
> how every line of code works, and the concepts behind each technology choice.

---

## Table of Contents

1. [What This Project Does](#1-what-this-project-does)
2. [The Big Picture — Architecture](#2-the-big-picture--architecture)
3. [Technology Stack & Why Each Was Chosen](#3-technology-stack--why-each-was-chosen)
4. [Data Flow — A Trade's Journey](#4-data-flow--a-trades-journey)
5. [File-by-File Breakdown](#5-file-by-file-breakdown)
   - [.env — Configuration](#51-env--configuration)
   - [docker-compose.yml — Infrastructure](#52-docker-composeyml--infrastructure)
   - [ingestion/producer.py — Data Ingestion](#53-ingestionproducerpy--data-ingestion)
   - [processing/consumer.py — Stream Processing](#54-processingconsumerpy--stream-processing)
   - [dashboard/app.py — Live Dashboard](#55-dashboardapppy--live-dashboard)
   - [mock_pipeline.py — Local Testing](#56-mock_pipelinepy--local-testing)
6. [Key Concepts Explained](#6-key-concepts-explained)
   - [WebSockets](#61-websockets)
   - [Apache Kafka](#62-apache-kafka)
   - [DuckDB](#63-duckdb)
   - [Streamlit](#64-streamlit)
7. [Financial Indicators Explained](#7-financial-indicators-explained)
   - [OHLCV](#71-ohlcv)
   - [VWAP](#72-vwap)
   - [Moving Averages](#73-moving-averages)
   - [is_buyer_maker](#74-is_buyer_maker)
8. [The SQL Queries — Line by Line](#8-the-sql-queries--line-by-line)
9. [The Windows File-Lock Problem & Solution](#9-the-windows-file-lock-problem--solution)
10. [How Streamlit Auto-Refresh Works](#10-how-streamlit-auto-refresh-works)
11. [Run Instructions](#11-run-instructions)
12. [How to Extend the Project](#12-how-to-extend-the-project)

---

## 1. What This Project Does

Crypto Pulse is a **real-time data pipeline** that tracks live Bitcoin (BTC/USDT) trades and
visualises them on a professional trading dashboard that updates every 2 seconds.

Here is what happens continuously while the system is running:

1. Binance, one of the world's largest cryptocurrency exchanges, publishes every single trade
   that happens on the BTC/USDT market (buyers and sellers being matched) to a public WebSocket
   stream — no account or API key needed.

2. Our producer connects to that stream and forwards each trade event into **Apache Kafka**, a
   message broker that acts as a highly reliable middleman. This decouples the data source from
   the data consumers.

3. Our consumer reads from Kafka and writes each trade as a row into a **DuckDB** database file
   on disk — a lightweight analytical database that stores the `trades` table.

4. A **Streamlit** dashboard reads from DuckDB every 2 seconds and displays live charts, metrics,
   and a colour-coded trade feed — no page refresh needed.

The key engineering insight is the **separation of concerns**: each stage (ingest, process, store,
visualise) is a separate process that can fail or restart independently, and Kafka acts as the
durable buffer between them.

---

## 2. The Big Picture — Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          CRYPTO PULSE ARCHITECTURE                          │
└─────────────────────────────────────────────────────────────────────────────┘

  EXTERNAL                  INGESTION              BROKER             PROCESSING
 ┌──────────┐  WebSocket   ┌───────────┐   JSON   ┌──────────┐      ┌──────────┐
 │  Binance │─────────────▶│ producer  │──────────▶│  Kafka   │─────▶│ consumer │
 │   WSS    │  trade event │   .py     │  message  │  topic:  │      │   .py    │
 └──────────┘              └───────────┘           │  crypto- │      └────┬─────┘
                                                   │  trades  │           │
                                                   └──────────┘           │ INSERT
                                                  (Docker)                │
                                                                          ▼
                                                                   ┌──────────────┐
  VISUALISATION                                                     │    DuckDB    │
 ┌────────────────────────────────────────┐  SQL query every 2s    │ trades.duckdb│
 │         Streamlit Dashboard            │◀───────────────────────│              │
 │  ┌──────┐ ┌─────────┐ ┌────────────┐  │                        └──────────────┘
 │  │Price │ │Candle   │ │  Trades    │  │
 │  │cards │ │stick +  │ │  table     │  │
 │  └──────┘ │Volume   │ └────────────┘  │
 │           └─────────┘                 │
 └────────────────────────────────────────┘
         http://localhost:8501
```

**Without Docker (development / testing mode):**

```
  mock_pipeline.py
  ┌─────────────────────────────────────────────┐
  │  Random walk price generator                │
  │  → writes directly to DuckDB (no Kafka)     │
  │  → releases file lock after each write      │
  └─────────────────────────────────────────────┘
                    │
                    ▼
            DuckDB trades.duckdb  ←──  Dashboard reads this
```

---

## 3. Technology Stack & Why Each Was Chosen

### Binance Public WebSocket (Data Source)

- **What:** Binance exposes a free, unauthenticated WebSocket stream for every trading pair.
  `wss://stream.binance.com:9443/ws/btcusdt@trade` sends a JSON message for every single
  trade execution on BTC/USDT — typically 5–30 messages per second.
- **Why:** No API key, no rate limits on this endpoint, real data, and the format is simple JSON.
  It is a standard choice for crypto data pipeline demos.

### Apache Kafka (Message Broker)

- **What:** Kafka is a distributed, append-only log. Producers write messages to **topics**;
  consumers read from topics at their own pace. Messages are stored durably on disk.
- **Why chosen over alternatives:**
  - **vs. direct write to DB from producer:** Decouples ingestion from storage. If the DB is slow
    or the consumer crashes, Kafka holds the messages until the consumer recovers.
  - **vs. Redis pub/sub:** Kafka persists messages to disk with configurable retention. Redis
    pub/sub drops messages if no consumer is listening.
  - **vs. RabbitMQ:** Kafka is designed for high-throughput streaming; RabbitMQ is better for
    task queues. For time-series market data, Kafka's log model is the industry standard.
- **Who uses Kafka:** Confluent reports that 80% of Fortune 100 companies use Kafka. Every major
  trading platform (Robinhood, Coinbase, LinkedIn) uses Kafka for market data pipelines.

### DuckDB (Storage / Analytics)

- **What:** DuckDB is an embedded, column-oriented analytical database. It runs inside your
  Python process — no server needed. Think of it as SQLite but designed for analytical queries
  (aggregations, window functions, time bucketing) rather than transactional workloads.
- **Why chosen over alternatives:**
  - **vs. SQLite:** DuckDB is 10–100x faster for aggregation queries (GROUP BY, window
    functions) because it uses columnar storage and vectorised execution.
  - **vs. PostgreSQL/MySQL:** No server to install or manage. Perfect for a local portfolio
    project.
  - **vs. plain CSV/Parquet files:** DuckDB can query Parquet too, but also supports live writes
    and complex SQL (window functions, time_bucket) that raw Parquet cannot.
  - **vs. InfluxDB:** DuckDB is SQL-standard, easier to learn, and needs no separate process.
- **Key limitation:** DuckDB uses exclusive file locking on Windows. Only one process can hold a
  write connection at a time. We solved this — see Section 9.

### Streamlit (Dashboard)

- **What:** Streamlit is a Python framework that turns a plain Python script into an interactive
  web app. Each time the script runs (triggered by `st.rerun()`), it re-renders all widgets.
- **Why chosen over alternatives:**
  - **vs. Dash (Plotly):** Streamlit requires far less boilerplate. A full dashboard is ~150 lines
    vs ~400 in Dash.
  - **vs. Grafana:** Grafana is powerful but requires a separate server and config files.
    Streamlit is pure Python.
  - **vs. Jupyter:** Jupyter notebooks don't auto-refresh or support user interaction without
    custom widgets.
  - **vs. Flask + Chart.js:** Would require writing HTML, JavaScript, and a REST API layer.
    Streamlit abstracts all of this.

### Plotly (Charts)

- **What:** Plotly is an interactive charting library. Unlike Matplotlib (static images), Plotly
  produces interactive HTML/SVG charts — hover tooltips, zoom, pan.
- **Why over `st.line_chart` / `st.bar_chart`:** Streamlit's built-in charts are wrappers around
  Altair/Vega-Lite. They don't support candlestick charts, subplot layouts, gauge indicators,
  or the per-bar color customisation we need for volume bars.

### kafka-python (Kafka Client)

- **What:** Pure Python client for Kafka — no JVM required. Provides `KafkaProducer` and
  `KafkaConsumer` classes.
- **Why not Faust or PySpark:** Both are excellent for stateful stream processing at scale.
  For this project, the processing is simple (parse + insert), so the overhead of a Spark cluster
  or an async Faust app is unnecessary. `kafka-python` is the right tool for simple pipelines.

### websocket-client (WebSocket Library)

- **What:** Provides `WebSocketApp`, a callback-driven WebSocket client.
- **Why callback-driven:** Binance sends messages continuously. The callback model (`on_message`,
  `on_error`, `on_close`) handles this naturally without needing async/await or threads manually.

### python-dotenv (.env Loading)

- **What:** Reads a `.env` file and injects values into `os.environ`.
- **Why:** A fundamental 12-Factor App principle — all configuration comes from the environment,
  not hardcoded in source code. This makes the project trivially deployable to any environment
  (local, Docker, cloud) by changing only the `.env` file.

---

## 4. Data Flow — A Trade's Journey

Let's trace a single real trade — say, someone buying 0.005 BTC at $62,345.12 — through the
entire system.

### Step 1: Binance emits a trade event

The moment the trade is matched on Binance's order book, they push this JSON over the WebSocket:

```json
{
  "e": "trade",       // event type
  "E": 1746350400000, // event time (ms since epoch)
  "s": "BTCUSDT",     // symbol
  "t": 4218753,       // trade ID
  "p": "62345.12",    // price (always a string in Binance API)
  "q": "0.00500000",  // quantity (string)
  "b": 882341,        // buyer order ID
  "a": 882290,        // seller order ID
  "T": 1746350400123, // trade time (ms since epoch) — different from event time
  "m": false,         // is_buyer_maker: was the buyer the market maker?
  "M": true           // ignore this field
}
```

Notice: price and quantity are **strings**, not numbers. Binance always uses strings for
financial values to avoid floating-point precision issues in JSON parsers.

### Step 2: producer.py receives and parses the message

`on_message()` fires automatically (callback model):

```python
def on_message(ws, message: str) -> None:
    data = json.loads(message)      # parse JSON string → Python dict
    trade = {
        "symbol":         data["s"],        # "BTCUSDT"
        "price":          float(data["p"]), # 62345.12  (string → float)
        "quantity":       float(data["q"]), # 0.005
        "trade_time":     data["T"],        # 1746350400123 (raw ms timestamp)
        "is_buyer_maker": data["m"],        # False
    }
    _producer.send(KAFKA_TOPIC, trade)  # publish to Kafka
```

We only extract the 5 fields we care about and discard the rest. The `trade_time` field (`T`)
is the **actual trade execution time**, which is more accurate than the event broadcast time (`E`).

### Step 3: KafkaProducer serialises and sends

```python
KafkaProducer(
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
)
```

- `value_serializer`: converts our Python dict back to a JSON bytes string before sending.
  Kafka messages are always raw bytes — it has no concept of "data types".
- `acks="all"`: the producer waits for Kafka to confirm it wrote the message durably before
  returning. Safer than `acks=1` (only leader) or `acks=0` (fire and forget).

The message is now sitting in Kafka's `crypto-trades` topic, durable on disk.

### Step 4: consumer.py polls and reads

```python
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    auto_offset_reset="latest",
    group_id="crypto-pulse-consumer",
)
```

- `auto_offset_reset="latest"`: on first start, begin reading from the newest message (not the
  beginning of the topic). This means we only see new trades, not historical ones.
- `group_id`: Kafka tracks which messages each consumer group has processed using **offsets**
  (positions in the topic log). If the consumer crashes and restarts, Kafka knows where to resume.

### Step 5: consumer.py transforms and writes to DuckDB

```python
def process_message(trade: dict) -> None:
    trade_time = datetime.fromtimestamp(trade["trade_time"] / 1000)
    # trade["trade_time"] is 1746350400123 (milliseconds)
    # / 1000 → 1746350400.123 (seconds, what Python expects)
    # datetime.fromtimestamp() → datetime(2025, 5, 4, 13, 0, 0, 123000)
    conn = duckdb.connect(DUCKDB_PATH)
    conn.execute("INSERT INTO trades VALUES (?, ?, ?, ?, ?)", [...])
    conn.close()  # release file lock immediately
```

The key transformation: **millisecond Unix timestamp → Python datetime object → DuckDB TIMESTAMP**.

### Step 6: dashboard.py queries DuckDB every 2 seconds

```python
time.sleep(2)
st.rerun()  # re-runs the entire script from top
```

Each rerun runs all 4 SQL queries, builds fresh DataFrames, rebuilds all Plotly figures, and
re-renders every widget. Because Python is fast and DuckDB queries on 50,000 rows take under
10 ms, this is imperceptible to the user.

---

## 5. File-by-File Breakdown

### 5.1 `.env` — Configuration

```ini
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=crypto-trades
DUCKDB_PATH=data/trades.duckdb
BINANCE_WS_URL=wss://stream.binance.com:9443/ws/btcusdt@trade
```

Every script starts with:

```python
from dotenv import load_dotenv
load_dotenv()                          # reads .env → populates os.environ
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
```

The second argument to `os.getenv()` is the **default value** — if the environment variable is
not set at all (e.g. the `.env` file doesn't exist), the default is used. This makes the project
runnable without any `.env` file at all.

**Why not hardcode values?**
If `localhost:9092` is hardcoded in 3 files and you need to change it (e.g. to deploy to a remote
Kafka), you must find and edit 3 places. With `.env`, you change it once. It also keeps secrets
(API keys, passwords) out of version-controlled source code.

---

### 5.2 `docker-compose.yml` — Infrastructure

Docker Compose defines multi-container applications in a YAML file. We run two containers:

#### Zookeeper

```yaml
zookeeper:
  image: confluentinc/cp-zookeeper:7.4.0
  environment:
    ZOOKEEPER_CLIENT_PORT: 2181
    ZOOKEEPER_TICK_TIME: 2000
```

Zookeeper is Kafka's coordination service. It tracks which Kafka brokers are alive, stores
topic configurations, and manages leader election. In older Kafka versions (before 3.x), Kafka
cannot run without Zookeeper. The `TICK_TIME: 2000` means Zookeeper's internal heartbeat fires
every 2000 ms.

#### Kafka

```yaml
kafka:
  depends_on:
    zookeeper:
      condition: service_healthy  # wait for Zookeeper to be ready first
  environment:
    KAFKA_BROKER_ID: 1
    KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
    KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    KAFKA_LOG_RETENTION_HOURS: 1
```

- `KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092`: Kafka listens on ALL network interfaces inside
  the container on port 9092.
- `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092`: This is what Kafka tells clients to
  connect to. `localhost:9092` means "connect to port 9092 on the machine running this container"
  — which works because Docker maps the container's port 9092 to your host's port 9092 via
  `ports: - "9092:9092"`.
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"`: The `crypto-trades` topic is automatically created
  the first time the producer writes to it. We don't need to manually create it.
- `KAFKA_LOG_RETENTION_HOURS: 1`: Kafka deletes messages older than 1 hour. Fine for this
  project since the dashboard only shows the last 5 minutes anyway.
- `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`: The internal `__consumer_offsets` topic (where
  Kafka tracks consumer positions) normally has replication factor 3. We're running a single
  broker, so we set it to 1.

#### Healthchecks

```yaml
healthcheck:
  test: ["CMD", "bash", "-c", "echo ruok | nc localhost 2181"]
  interval: 10s
  retries: 5
```

`ruok` is Zookeeper's "are you ok?" command. It responds with `imok` if healthy. Docker uses
this to know when Zookeeper is truly ready — not just started, but actually accepting connections.
The `condition: service_healthy` in the Kafka service means Kafka won't start until Zookeeper
passes its healthcheck.

---

### 5.3 `ingestion/producer.py` — Data Ingestion

This file has one job: connect to Binance's WebSocket and forward every message to Kafka.

#### Connection retry logic

```python
def get_producer(retries: int = 10, delay: float = 3.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            p = KafkaProducer(...)
            return p
        except NoBrokersAvailable:
            print(f"Kafka not ready (attempt {attempt}/{retries})...")
            time.sleep(delay)
    sys.exit(1)
```

`KafkaProducer.__init__()` immediately tries to connect to the broker. If Kafka is still starting
up (takes ~10 seconds), it raises `NoBrokersAvailable`. The retry loop means you can run
`python producer.py` the moment you run `docker-compose up` — it will wait patiently.

#### WebSocketApp callbacks

The `websocket-client` library uses a callback pattern:

```python
ws_app = websocket.WebSocketApp(
    BINANCE_WS_URL,
    on_open=on_open,       # fires once, when connection is established
    on_message=on_message, # fires for every incoming message
    on_error=on_error,     # fires on any WebSocket error
    on_close=on_close,     # fires when connection closes
)
ws_app.run_forever(reconnect=5)  # auto-reconnect after 5 seconds if disconnected
```

`run_forever()` blocks the main thread in an event loop, processing callbacks as messages
arrive. The `reconnect=5` parameter makes it automatically re-establish the connection if
Binance disconnects us (which happens periodically).

#### Why `acks="all"`?

```python
KafkaProducer(acks="all")
```

With `acks="all"`, the producer's `send()` call does not return until Kafka has written the
message to disk and acknowledged it. This means if Kafka crashes right after `send()`, the
message is guaranteed to be there when Kafka restarts. The cost is slightly higher latency per
message — acceptable for our 5–30 msg/sec throughput.

#### `_producer.flush()` on shutdown

```python
finally:
    _producer.flush()  # wait for all buffered messages to be sent
    _producer.close()
```

`KafkaProducer` batches messages internally for efficiency. `flush()` blocks until all buffered
messages have been acknowledged by Kafka. Without this, Ctrl+C could lose the last few messages.

---

### 5.4 `processing/consumer.py` — Stream Processing

This file reads from Kafka and writes to DuckDB.

#### ensure_db() — Idempotent initialisation

```python
def ensure_db() -> None:
    conn = duckdb.connect(DUCKDB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS trades (
            symbol         VARCHAR,
            price          DOUBLE,
            quantity       DOUBLE,
            trade_time     TIMESTAMP,
            is_buyer_maker BOOLEAN
        )
    """)
    conn.close()
```

`CREATE TABLE IF NOT EXISTS` is idempotent — it only creates the table if it doesn't already
exist. Running this 100 times is identical to running it once. This is safe to call every time
the consumer starts.

**Schema design decisions:**
- `price DOUBLE`: Doubles have 15–16 significant digits of precision. BTC prices are typically
  $20,000–$100,000 with 2 decimal places — well within double precision.
- `trade_time TIMESTAMP`: Stored as a microsecond-precision datetime. DuckDB can efficiently
  filter, bucket, and window-aggregate over timestamps.
- `is_buyer_maker BOOLEAN`: A single bit. Critical for buy/sell pressure analysis.

#### Consumer configuration

```python
KafkaConsumer(
    KAFKA_TOPIC,
    auto_offset_reset="latest",   # start from newest messages
    group_id="crypto-pulse-consumer",
    consumer_timeout_ms=-1,       # block forever waiting for messages
)
```

`consumer_timeout_ms=-1` means `for msg in consumer:` blocks indefinitely until a message
arrives, then processes it, then blocks again. This is the correct pattern for a long-running
consumer. Without this (default is `consumer_timeout_ms=None` which raises `StopIteration`
after the consumer catches up), the for-loop would exit.

#### Write-and-release pattern

```python
def process_message(trade: dict) -> None:
    conn = duckdb.connect(DUCKDB_PATH)   # acquire write lock
    conn.execute("INSERT INTO trades VALUES (?, ?, ?, ?, ?)", [...])
    conn.close()                          # release write lock
```

Opening and closing a DuckDB connection for every message has a small cost (microseconds) but
solves the Windows file-locking problem. See Section 9 for the full explanation.

#### Parameterised queries

```python
conn.execute("INSERT INTO trades VALUES (?, ?, ?, ?, ?)", [val1, val2, ...])
```

The `?` placeholders are filled by the list. This prevents **SQL injection** (malicious data in
a message string corrupting your SQL) and is faster (DuckDB can pre-compile the query plan).
Never build SQL strings with f-strings when inserting user/external data.

---

### 5.5 `dashboard/app.py` — Live Dashboard

This is the most complex file. Let's break it down section by section.

#### Module-level code vs. function-level code

In Streamlit, the **entire script runs from top to bottom on every refresh**. Code at module
level runs every 2 seconds. This is different from a normal Python program where module-level
code runs once.

```python
# This runs every 2 seconds:
ohlcv_df = query_db(OHLCV_SQL)
stats_df  = query_db(STATS_SQL)
```

This is intentional — we *want* fresh data on every run.

#### Session state — persisting data across reruns

```python
if "prev_price" not in st.session_state:
    st.session_state.prev_price = None
```

Streamlit's `session_state` is a dictionary that survives across reruns (but not browser
refreshes). We use it for:

- `prev_price`: the price on the *previous* tick, so we can compute `current - previous = delta`.
  Without session state, every rerun would compare the price to itself (delta = 0).
- `session_open`: the price when the dashboard first loaded. Used to calculate how much BTC has
  moved since the session started.
- `tick_count`: counts how many times the script has re-run — displayed in the footer and
  sidebar for debugging.

#### query_db() — retry-on-lock helper

```python
def query_db(sql: str, retries: int = 8, delay: float = 0.15) -> pd.DataFrame:
    for _ in range(retries):
        conn = None
        try:
            conn = duckdb.connect(DUCKDB_PATH, read_only=True)
            return conn.execute(sql).df()
        except duckdb.IOException:     # file is locked by the writer
            time.sleep(delay)          # wait 150ms then retry
        except Exception:
            return _EMPTY              # any other error → empty DataFrame
        finally:
            if conn:
                conn.close()           # ALWAYS release the lock
    return _EMPTY
```

Key points:
- `read_only=True`: DuckDB allows multiple simultaneous read-only connections, but only one
  write connection. We must declare read-only so DuckDB knows we won't modify data.
- The `finally` block always runs — even if `return` was hit inside `try`. This guarantees the
  connection is closed even if the query raises an exception.
- Returns `_EMPTY` (an empty DataFrame) rather than raising, so the dashboard gracefully shows
  a "no data" message instead of crashing.

#### Custom CSS via `st.markdown(unsafe_allow_html=True)`

```python
st.markdown("""
<style>
    .stApp { background-color: #0d1117; }
    [data-testid="stMetric"] {
        background: #161b22;
        border: 1px solid #30363d;
        border-radius: 10px;
    }
</style>
""", unsafe_allow_html=True)
```

Streamlit injects arbitrary HTML/CSS into the page when `unsafe_allow_html=True`. We use CSS
selectors that target Streamlit's internal `data-testid` attributes to style components that
Streamlit doesn't expose style props for. The colour palette (`#0d1117`, `#161b22`, `#30363d`)
is GitHub's dark theme — familiar to developers and high-contrast.

#### The OHLCV candlestick chart with Plotly subplots

```python
fig = make_subplots(
    rows=2, cols=1,
    shared_xaxes=True,       # zoom on one chart zooms the other
    row_heights=[0.72, 0.28],  # price chart is taller than volume chart
)
```

`make_subplots` creates a figure with two vertically stacked charts sharing an X axis. When you
zoom into a time range on the candlestick, the volume bars below zoom to the same range.

```python
go.Candlestick(
    x=ohlcv_df["bucket"],    # time axis
    open=ohlcv_df["open"],   # first price in the bucket
    high=ohlcv_df["high"],   # highest price in the bucket
    low=ohlcv_df["low"],     # lowest price in the bucket
    close=ohlcv_df["close"], # last price in the bucket
    increasing=dict(fillcolor="#26a69a"),  # green when close > open
    decreasing=dict(fillcolor="#ef5350"),  # red when close < open
)
```

#### Volume bar colours

```python
vol_colors = [
    "#26a69a" if c >= o else "#ef5350"
    for c, o in zip(ohlcv_df["close"], ohlcv_df["open"])
]
```

A list comprehension that produces a colour for each bar: green if the candle closed up, red if
it closed down. This is standard in trading charts — it immediately connects the volume to the
price direction.

#### Moving average window functions

The MA chart is powered by a SQL window function (see Section 8), and rendered as three
`go.Scatter` traces on the same figure:

```python
go.Scatter(x=ma_df["trade_time"], y=ma_df["ma_fast"], name="MA-6", ...)
go.Scatter(x=ma_df["trade_time"], y=ma_df["ma_mid"],  name="MA-12", ...)
go.Scatter(x=ma_df["trade_time"], y=ma_df["ma_slow"], name="MA-30", ...)
```

#### Live trades table with row-level colouring

```python
def _row_color(row):
    if row["Side"] == "BUY":
        bg = "rgba(38,166,154,0.10)"
        fg = "#26a69a"
    else:
        bg = "rgba(239,83,80,0.10)"
        fg = "#ef5350"
    styles = [f"background-color:{bg}" for _ in row]
    styles[-1] = f"background-color:{bg};color:{fg};font-weight:700"
    return styles

st.dataframe(tbl.style.apply(_row_color, axis=1), ...)
```

`DataFrame.style.apply()` applies a function row-by-row (`axis=1`). The function returns a list
of CSS strings, one per column. The last column (Side) gets extra bold colouring. `rgba` colours
with low alpha (0.10) give a subtle tint without hiding the text.

---

### 5.6 `mock_pipeline.py` — Local Testing

This file exists to make the project testable without Docker, Kafka, or internet access.

#### Random walk price simulation

```python
def generate_trade(price: float) -> tuple[dict, float]:
    change_pct = random.gauss(0.00005, 0.0003)
    new_price  = round(price * (1 + change_pct), 2)
```

`random.gauss(mean, std_dev)` draws from a **Gaussian (normal) distribution**:
- `mean = 0.00005`: a tiny positive drift per tick (~+0.005% per tick × 10 ticks/sec = +0.05%/sec).
  This means prices slowly trend upward — realistic for a bull market.
- `std_dev = 0.0003`: each tick, the price moves ~±0.03%. At $62,000, that's ±$18.60 per tick.
  Real BTC volatility is roughly this magnitude.

This produces a **Geometric Brownian Motion** — the same mathematical model used in the
Black-Scholes options pricing formula.

#### Exponential distribution for trade sizes

```python
quantity = round(random.expovariate(1 / 0.015), 6)
```

`expovariate(lamda)` draws from an exponential distribution with mean `1/lamda = 0.015 BTC`.
Trade sizes in crypto markets follow a power law / exponential distribution: most trades are
small, very few are large. An exponential distribution captures this shape well.

---

## 6. Key Concepts Explained

### 6.1 WebSockets

HTTP is a **request-response** protocol: the client asks, the server answers, the connection
closes. You cannot receive data unless you ask for it.

WebSockets are a **persistent, full-duplex** protocol: after the initial HTTP "upgrade"
handshake, the connection stays open and either side can send data at any time.

```
HTTP (polling, every 1s):          WebSocket (streaming):
Client: "any new trades?"          Client: [one-time handshake]
Server: "no"                       Server: "trade: BTC $62,345"
Client: "any new trades?"          Server: "trade: BTC $62,346"
Server: "yes: $62,345"             Server: "trade: BTC $62,344"
...                                (continuous, low latency)
```

For market data, WebSockets are essential. HTTP polling at 1-second intervals introduces 0–1
seconds of lag, misses trades that happen between polls, and creates unnecessary server load.
Binance's WebSocket feed delivers each trade within milliseconds of execution.

### 6.2 Apache Kafka

Kafka is best understood as a **durable, distributed commit log**.

**Topics:** A topic is a named stream of messages. Think of it as an infinite, append-only file.
Our topic is `crypto-trades`. Each message written to the topic gets a sequential **offset** (0,
1, 2, 3, ...).

**Partitions:** Topics are split into partitions for parallelism. We use 1 partition (default)
since we have 1 producer and 1 consumer.

**Producers:** Write messages to a topic. Messages are just bytes — Kafka doesn't care about
the content. Our producer serialises Python dicts to JSON bytes.

**Consumers:** Read messages from a topic, starting at a given offset. Kafka tracks each
consumer group's offset so it knows where to resume after a restart.

**Why Kafka is reliable:**
- Messages are written to disk before acknowledgement (`acks="all"`)
- Messages are retained for a configurable period (1 hour in our setup) even after being read
- Consumer offsets are stored in Kafka itself, so consumers can restart without losing their place

```
Topic: crypto-trades
│
▼
Offset 0: {"symbol":"BTCUSDT","price":62345.12,...}
Offset 1: {"symbol":"BTCUSDT","price":62346.00,...}
Offset 2: {"symbol":"BTCUSDT","price":62340.50,...}
Offset 3: {"symbol":"BTCUSDT","price":62351.20,...}
          ▲
          Consumer is here (has read offsets 0-2, next reads 3)
```

### 6.3 DuckDB

DuckDB stores data in **columnar format** on disk. In a row-oriented database (like SQLite),
a table's data looks like:

```
Row 1: [BTCUSDT, 62345.12, 0.005, 2025-05-04 13:00:00, false]
Row 2: [BTCUSDT, 62346.00, 0.012, 2025-05-04 13:00:01, true]
Row 3: [BTCUSDT, 62340.50, 0.003, 2025-05-04 13:00:02, false]
```

In a column-oriented database (DuckDB), the same data is stored as:

```
Column "price":      [62345.12, 62346.00, 62340.50, ...]
Column "quantity":   [0.005,    0.012,    0.003,    ...]
Column "trade_time": [2025-..., 2025-..., 2025-..., ...]
```

When we run `SELECT AVG(price) FROM trades`, DuckDB only reads the `price` column off disk —
it never touches `symbol`, `quantity`, etc. This makes aggregation queries dramatically faster.

DuckDB also uses **vectorised execution**: instead of processing one row at a time, it processes
a vector (batch) of values at once, enabling CPU SIMD instructions to operate on multiple values
in parallel.

### 6.4 Streamlit

Streamlit's execution model is unusual and worth understanding deeply.

**Every widget call both renders AND reads:**

```python
auto_refresh = st.toggle("Auto-refresh", value=True)
# After this line:
# - A toggle widget appears on the page
# - auto_refresh == True (the current state of the toggle)
```

When a user interacts with a widget (flips the toggle), Streamlit re-runs the entire script
from top to bottom. The widget returns the new value on re-run.

**`st.rerun()` forces an immediate re-run:**

```python
time.sleep(2)
st.rerun()
```

After rendering all widgets, the script sleeps 2 seconds, then calls `st.rerun()`, which
triggers a fresh execution. This is our auto-refresh mechanism.

**`st.session_state` bridges re-runs:**

Without session state, every re-run starts with a blank slate — all local variables are
re-initialised. Session state is the only way to persist values between runs within the same
browser session.

---

## 7. Financial Indicators Explained

### 7.1 OHLCV

OHLCV stands for **Open, High, Low, Close, Volume**. It is the universal format for representing
price data over a time period (a "candle" or "bucket").

Given all trades in a 15-second window:

- **Open:** Price of the *first* trade in the window
- **High:** Highest price of *any* trade in the window
- **Low:** Lowest price of *any* trade in the window
- **Close:** Price of the *last* trade in the window
- **Volume:** Sum of *all* quantities in the window (in BTC)

```
Time window: 13:00:00 → 13:00:15

Trades:
  13:00:01  $62,345.12  0.005 BTC
  13:00:06  $62,352.00  0.012 BTC   ← high
  13:00:09  $62,340.50  0.003 BTC   ← low
  13:00:13  $62,348.75  0.008 BTC   ← close

OHLCV:
  Open:   $62,345.12  (first trade)
  High:   $62,352.00  (maximum)
  Low:    $62,340.50  (minimum)
  Close:  $62,348.75  (last trade)
  Volume: 0.028 BTC   (0.005+0.012+0.003+0.008)
```

A **candlestick** is a visual representation of one OHLCV period:
- The body (filled rectangle) spans from Open to Close
- Green body = Close > Open (price went up during the period)
- Red body = Close < Open (price went down)
- The wicks (thin lines above/below) show the High and Low extremes

### 7.2 VWAP

**Volume-Weighted Average Price** is the average price weighted by how much BTC was traded at
each price. It is the fairest single-number representation of "what did BTC cost on average,
accounting for the size of each trade?"

```
Formula: VWAP = Σ(price × quantity) / Σ(quantity)

Example:
  Trade 1: $62,345 × 0.005 =   311.725
  Trade 2: $62,352 × 0.012 =   748.224
  Trade 3: $62,340 × 0.003 =   187.020
  Trade 4: $62,348 × 0.008 =   498.784

  Sum(price × qty) = 1,745.753
  Sum(qty)         = 0.028 BTC
  VWAP             = 1,745.753 / 0.028 = $62,348.32
```

Simple average would give $62,346.37. VWAP gives more weight to the large 0.012 BTC trade at
$62,352, pulling the average slightly higher.

**Why VWAP matters:** If the current price is *above* VWAP, buyers have been more aggressive
than sellers — bullish signal. If *below* VWAP, sellers have been dominant. Many institutional
traders use VWAP as a benchmark: "did I buy below the day's average price?"

In the dashboard:
```python
delta=f"Price {_arrow(vwap_diff)}${abs(vwap_diff):.2f} vs VWAP"
```
This shows whether the current price is above or below the session's VWAP.

### 7.3 Moving Averages

A moving average smooths out short-term price noise to reveal the underlying trend. We compute
three, each over a different lookback window:

```
MA-6  (fast):  average of the last 6 trades   → reacts quickly to price changes
MA-12 (mid):   average of the last 12 trades  → medium smoothing
MA-30 (slow):  average of the last 30 trades  → slow, trend-following
```

**Crossovers** are the key signal: when MA-6 crosses above MA-30, price momentum is turning
upward (potential buy signal). When MA-6 crosses below MA-30, momentum is turning down.

In the dashboard, the three MAs are plotted over the raw price:
- MA-6 in blue (`#58a6ff`) — closest to the raw price line
- MA-12 in gold (`#f0b90b`) — intermediate
- MA-30 in purple (`#bc8cff`) — smoothest, slowest

### 7.4 `is_buyer_maker`

In an order book, trades happen when a **taker** order matches a resting **maker** order:

- **Maker:** placed a limit order that sits in the order book and waits.
- **Taker:** placed a market order (or aggressive limit) that immediately matches against
  the maker's resting order.

`is_buyer_maker = true` means the buyer was the maker — they had a passive buy limit order
sitting in the book, and a seller came in aggressively and filled it. This is classified as a
**sell-driven trade** (selling pressure).

`is_buyer_maker = false` means the buyer was the taker — they aggressively bought against a
resting sell order. This is classified as a **buy-driven trade** (buying pressure).

```python
# In the dashboard:
buy_pct = COUNT(*) FILTER (WHERE is_buyer_maker = false) * 100.0 / COUNT(*)
```

Buy pressure > 50% means more trades are buyer-initiated. This typically correlates with
upward price movement.

In the trades table:
```python
display["Side"] = display["is_buyer_maker"].map({False: "BUY", True: "SELL"})
```

---

## 8. The SQL Queries — Line by Line

### STATS_SQL — Scalar metrics for the top row

```sql
SELECT
    arg_max(price, trade_time)                                          AS last_price,
    max(price)                                                          AS session_high,
    min(price)                                                          AS session_low,
    sum(price * quantity) / sum(quantity)                               AS vwap,
    sum(quantity)                                                       AS total_volume,
    count(*)                                                            AS trade_count,
    count(*) FILTER (WHERE is_buyer_maker = false) * 100.0 / count(*)  AS buy_pct
FROM trades
WHERE trade_time >= CURRENT_TIMESTAMP - INTERVAL '300 seconds'
```

- `arg_max(price, trade_time)`: returns the `price` value at the row where `trade_time` is
  maximum — i.e., the most recent trade's price. Standard SQL doesn't have this; DuckDB's
  `arg_max` is a DuckDB-specific aggregate.
- `CURRENT_TIMESTAMP - INTERVAL '300 seconds'`: filters to the last 5 minutes. The dashboard
  computes this dynamically from the `lookback_secs` variable (varies by selected time range).
- `count(*) FILTER (WHERE is_buyer_maker = false)`: a filtered aggregate — counts only the rows
  where the condition is true. This is ANSI SQL:2003 syntax, supported by DuckDB, PostgreSQL,
  and SQLite (not MySQL).

### OHLCV_SQL — Candlestick data

```sql
SELECT
    time_bucket(INTERVAL '15 seconds', trade_time)  AS bucket,
    arg_min(price, trade_time)                       AS open,
    max(price)                                       AS high,
    min(price)                                       AS low,
    arg_max(price, trade_time)                       AS close,
    sum(quantity)                                    AS volume,
    sum(price * quantity) / sum(quantity)            AS vwap
FROM trades
WHERE trade_time >= CURRENT_TIMESTAMP - INTERVAL '300 seconds'
GROUP BY bucket
ORDER BY bucket
```

- `time_bucket(INTERVAL '15 seconds', trade_time)`: DuckDB function that rounds a timestamp
  *down* to the nearest bucket boundary. `13:00:07` → `13:00:00`; `13:00:22` → `13:00:15`.
  All trades within the same 15-second window get the same `bucket` value.
- `arg_min(price, trade_time)`: price at the minimum `trade_time` within the group = opening
  price. `arg_max` gives the closing price.
- `GROUP BY bucket`: collapses all trades in each time bucket into one row.

### MA_SQL — Moving averages via window functions

```sql
SELECT
    trade_time,
    price,
    avg(price) OVER (
        ORDER BY trade_time
        ROWS BETWEEN 5 PRECEDING AND CURRENT ROW
    ) AS ma_fast,
    avg(price) OVER (
        ORDER BY trade_time
        ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
    ) AS ma_slow
FROM trades
WHERE trade_time >= CURRENT_TIMESTAMP - INTERVAL '300 seconds'
ORDER BY trade_time
```

**Window functions** operate across a set of rows related to the current row without collapsing
them (unlike `GROUP BY`). The `OVER` clause defines the window.

- `ORDER BY trade_time`: rows within the window are ordered by time.
- `ROWS BETWEEN 5 PRECEDING AND CURRENT ROW`: for each row, look at the current row plus the
  5 rows before it — a sliding window of 6 rows.
- `avg(price)`: compute the average of `price` over those 6 rows.

For the first 5 rows of the result, there aren't 6 preceding rows — DuckDB averages whatever
is available (1, 2, 3... rows). This means early MA values have fewer data points, which is
standard behaviour for MAs at the start of a dataset.

---

## 9. The Windows File-Lock Problem & Solution

This is a real engineering problem we hit and solved during development.

### Why it happens

DuckDB uses an **exclusive write lock** on the `.duckdb` file. On Linux/Mac, file locks are
advisory — processes can technically open a locked file (though they shouldn't). On Windows,
file locks are **mandatory** — the OS enforces them at the kernel level. No other process can
open the file for any reason while the lock is held.

Our original design:

```
consumer.py:
  conn = duckdb.connect(path)   ← acquires exclusive write lock
  while True:
      conn.execute(INSERT)       ← lock held continuously
      ...

dashboard/app.py:
  conn = duckdb.connect(path, read_only=True)  ← CRASH: "file in use"
```

The consumer held the lock from startup until shutdown. The dashboard could never connect.

### The solution: write-and-release

Instead of holding a persistent connection, we open, write, and close for every single message:

```
consumer.py per-message:
  conn = duckdb.connect(path)   ← acquire lock
  conn.execute(INSERT ...)      ← ~2ms
  conn.close()                  ← release lock immediately

dashboard.py per-refresh:
  conn = duckdb.connect(path, read_only=True)  ← acquire lock (succeeds!)
  df = conn.execute(SELECT ...).df()           ← ~5ms
  conn.close()                                 ← release lock
```

The write lock is held for ~2 milliseconds per trade. The dashboard retries up to 8 times with
150ms between attempts. The probability of a collision is `2ms / 1000ms = 0.2%` per attempt,
making retries almost never necessary.

### Why retries in both writer and reader?

Windows Defender and antivirus software sometimes scan newly written files before releasing them.
This can extend the effective lock time unexpectedly. The retry logic in `write_trade()` handles
the rare case where even the writer can't open its own file:

```python
def write_trade(trade: dict, retries: int = 10, delay: float = 0.1) -> None:
    for attempt in range(retries):
        try:
            conn = duckdb.connect(DUCKDB_PATH)
            conn.execute(INSERT ...)
            return  # success
        except duckdb.IOException:
            time.sleep(0.1)  # wait 100ms, retry
        finally:
            if conn: conn.close()
```

---

## 10. How Streamlit Auto-Refresh Works

Streamlit's execution model makes auto-refresh straightforward but non-obvious:

```python
# End of app.py:
if auto_refresh:
    time.sleep(refresh_secs)  # pause (dashboard is visible during this)
    st.rerun()                # trigger a full script re-execution
```

**What happens during `time.sleep(2)`?**
The script is paused, but the browser still shows the rendered dashboard. Streamlit keeps the
WebSocket connection to the browser open during the sleep. The page does *not* go blank.

**What `st.rerun()` does:**
1. Sends a signal to the Streamlit server to discard the current script execution
2. Starts a fresh execution from line 1 of `app.py`
3. The browser swaps in the newly rendered widgets

**Why not use `st.empty()` with a loop?**
Some tutorials use `while True:` with `st.empty().plotly_chart(...)` to update charts without
re-running the whole script. This is more complex to implement, harder to reason about, and
doesn't play well with sidebar widgets. `st.rerun()` is the officially recommended pattern.

**Session state survives reruns:**
`st.session_state` is preserved across `st.rerun()` calls within the same browser session.
It is *not* preserved if the browser tab is closed and reopened.

---

## 11. Run Instructions

### Full pipeline (with Docker)

```bash
# 1. Start Kafka infrastructure
docker-compose up -d

# Wait ~15 seconds for Kafka to be healthy, then verify:
docker-compose ps   # both services should show "(healthy)"

# 2. Install Python dependencies (first time only)
pip install -r requirements.txt
cp .env.example .env   # already done; edit only if needed

# 3. Start the Binance → Kafka producer (Terminal 1)
python ingestion/producer.py

# 4. Start the Kafka → DuckDB consumer (Terminal 2)
python processing/consumer.py

# 5. Launch the dashboard (Terminal 3)
streamlit run dashboard/app.py
# Opens automatically at http://localhost:8501

# To stop everything:
# Ctrl+C in each terminal, then:
docker-compose down
```

### Without Docker (synthetic data)

```bash
# Terminal 1 — generate synthetic trades
python mock_pipeline.py --fast        # 10 trades/sec
# or:
python mock_pipeline.py               # 1 trade/sec (realistic pacing)
# or:
python mock_pipeline.py --limit 200   # generate exactly 200 trades, then stop

# Terminal 2 — dashboard
streamlit run dashboard/app.py
```

### Sidebar controls

Once the dashboard is open:
- **Auto-refresh toggle**: turn off to freeze the dashboard (useful for inspecting a chart)
- **Interval slider**: 1–30 seconds between refreshes
- **Chart window**: changes how much history is shown and the OHLCV bucket size:
  - 1 min → 5-second buckets
  - 5 min → 15-second buckets (default)
  - 15 min → 30-second buckets
  - 1 hour → 2-minute buckets

---

## 12. How to Extend the Project

### Add more trading pairs

Change `BINANCE_WS_URL` in `.env` to use a combined stream:
```
BINANCE_WS_URL=wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade
```

Add a `symbol` filter to the dashboard sidebar and a `WHERE symbol = ?` clause to every query.

### Add Snowflake as a cloud warehouse

Create `warehouse/snowflake_loader.py` that reads from `trades.duckdb` and bulk-loads to
Snowflake using `snowflake-connector-python`. Run it as a separate process on a schedule
(e.g. every 5 minutes).

### Replace the mock pipeline with a real Kafka pipeline at scale

Use Faust for stateful streaming:
```python
import faust
app = faust.App("crypto-pulse", broker="kafka://localhost:9092")
trades_topic = app.topic("crypto-trades", value_type=Trade)

@app.agent(trades_topic)
async def process(stream):
    async for trade in stream:
        await write_to_duckdb(trade)
```
Faust supports windowed aggregations, stateful joins, and exactly-once semantics.

### Add price alerts

```python
# In dashboard/app.py, after computing last_price:
ALERT_THRESHOLD = float(os.getenv("PRICE_ALERT_THRESHOLD", "0"))
if ALERT_THRESHOLD > 0 and last_price > ALERT_THRESHOLD:
    st.toast(f"Price alert! BTC hit ${last_price:,.2f}", icon="🔔")
```

### Deploy to Streamlit Cloud

1. Push the repo to GitHub (add `data/` to `.gitignore`)
2. Create a `streamlit_app.py` at the root that imports from `dashboard/app.py`
3. Connect the repo at [share.streamlit.io](https://share.streamlit.io)
4. Set `DUCKDB_PATH` in Streamlit Cloud secrets to point to a shared volume or S3-backed file

### Add technical indicators

DuckDB supports arbitrary window functions. Examples:

```sql
-- RSI (Relative Strength Index) — measures overbought/oversold
-- Requires calculating average gains and losses over 14 periods

-- Bollinger Bands — standard deviation bands around a moving average
SELECT
    trade_time,
    price,
    avg(price) OVER w                              AS ma_20,
    avg(price) OVER w + 2 * stddev(price) OVER w  AS upper_band,
    avg(price) OVER w - 2 * stddev(price) OVER w  AS lower_band
FROM trades
WINDOW w AS (ORDER BY trade_time ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)
```
