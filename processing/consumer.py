import json
import os
import sys
import time
from datetime import datetime

import duckdb
from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto-trades")
DUCKDB_PATH = os.getenv("DUCKDB_PATH", "data/trades.duckdb")

CREATE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS trades (
        symbol        VARCHAR,
        price         DOUBLE,
        quantity      DOUBLE,
        trade_time    TIMESTAMP,
        is_buyer_maker BOOLEAN
    )
"""


def ensure_db() -> None:
    """Create the DB file + schema once. Releases the lock immediately."""
    db_dir = os.path.dirname(DUCKDB_PATH)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)
    conn = duckdb.connect(DUCKDB_PATH)
    conn.execute(CREATE_TABLE_SQL)
    conn.close()
    print(f"DuckDB ready at {DUCKDB_PATH}")


def get_consumer(retries: int = 10, delay: float = 3.0) -> KafkaConsumer:
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="crypto-pulse-consumer",
                consumer_timeout_ms=-1,
            )
            print(f"Kafka consumer connected to {KAFKA_BROKER}, topic={KAFKA_TOPIC}")
            return consumer
        except NoBrokersAvailable:
            print(f"Kafka not ready (attempt {attempt}/{retries}), retrying in {delay}s...")
            time.sleep(delay)
    print("ERROR: Could not connect to Kafka. Is docker-compose up?")
    sys.exit(1)


def process_message(trade: dict) -> None:
    """Open → insert → close. Holds file lock for milliseconds only."""
    trade_time = datetime.fromtimestamp(trade["trade_time"] / 1000)
    conn = duckdb.connect(DUCKDB_PATH)
    conn.execute(
        "INSERT INTO trades VALUES (?, ?, ?, ?, ?)",
        [
            trade["symbol"],
            trade["price"],
            trade["quantity"],
            trade_time,
            trade["is_buyer_maker"],
        ],
    )
    conn.close()


def main() -> None:
    ensure_db()
    consumer = get_consumer()

    print("Consuming messages — press Ctrl+C to stop.\n")
    try:
        for msg in consumer:
            trade = msg.value
            process_message(trade)      # open → insert → close per message
            print(
                f"Stored: {trade['symbol']} @ ${trade['price']:,.2f} "
                f"qty={trade['quantity']}  "
                f"buyer_maker={trade['is_buyer_maker']}"
            )
    except KeyboardInterrupt:
        print("\nStopping consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
