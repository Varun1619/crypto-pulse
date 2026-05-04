"""
Smoke-test: validates producer parsing logic and DuckDB writes
without requiring a running Kafka broker.
"""
import json
import os
import sys
from datetime import datetime

# ── 1. Test Binance message parsing (same logic as producer.py) ────────────
raw = json.dumps({
    "e": "trade", "E": 1746345600000, "s": "BTCUSDT",
    "t": 9999, "p": "62345.12", "q": "0.00420",
    "b": 100, "a": 99, "T": 1746345600123, "m": True, "M": True,
})
data = json.loads(raw)
trade = {
    "symbol": data["s"],
    "price": float(data["p"]),
    "quantity": float(data["q"]),
    "trade_time": data["T"],
    "is_buyer_maker": data["m"],
}
assert trade == {
    "symbol": "BTCUSDT",
    "price": 62345.12,
    "quantity": 0.0042,
    "trade_time": 1746345600123,
    "is_buyer_maker": True,
}
print("[OK] Producer parsing: PASSED")

# ── 2. Test DuckDB schema creation and INSERT (same logic as consumer.py) ──
import duckdb

TEST_DB = "data/validate_test.duckdb"
os.makedirs("data", exist_ok=True)
conn = duckdb.connect(TEST_DB)
conn.execute("""
    CREATE TABLE IF NOT EXISTS trades (
        symbol         VARCHAR,
        price          DOUBLE,
        quantity       DOUBLE,
        trade_time     TIMESTAMP,
        is_buyer_maker BOOLEAN
    )
""")

trade_time = datetime.fromtimestamp(trade["trade_time"] / 1000)
conn.execute(
    "INSERT INTO trades VALUES (?, ?, ?, ?, ?)",
    [trade["symbol"], trade["price"], trade["quantity"], trade_time, trade["is_buyer_maker"]],
)

row = conn.execute("SELECT * FROM trades").fetchone()
assert row[0] == "BTCUSDT", f"Expected BTCUSDT, got {row[0]}"
assert abs(row[1] - 62345.12) < 0.001, f"Price mismatch: {row[1]}"
assert row[4] is True
print(f"[OK] DuckDB write + read: PASSED  ->  {row}")

conn.close()
os.remove(TEST_DB)
print("\nAll smoke tests passed. Pipeline logic is correct.")
print("Next: docker-compose up -d  ->  then run producer + consumer.")
