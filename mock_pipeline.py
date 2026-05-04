"""
mock_pipeline.py — Kafka-free end-to-end test.

Generates realistic BTC/USDT synthetic trades using a random walk
and writes them directly to DuckDB — no Kafka, no internet needed.

Usage:
    python mock_pipeline.py              # runs until Ctrl+C (~1 trade/sec)
    python mock_pipeline.py --limit 50  # stops after 50 trades
    python mock_pipeline.py --fast       # ~10 trades/sec (fills data quickly)
"""
import argparse
import os
import random
import sys
import time
from datetime import datetime

import duckdb
from dotenv import load_dotenv

load_dotenv()

DUCKDB_PATH = os.getenv("DUCKDB_PATH", "data/trades.duckdb")

CREATE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS trades (
        symbol         VARCHAR,
        price          DOUBLE,
        quantity       DOUBLE,
        trade_time     TIMESTAMP,
        is_buyer_maker BOOLEAN
    )
"""

# Realistic BTC starting price with a random walk
BASE_PRICE  = 62_000.0
SYMBOL      = "BTCUSDT"


def ensure_db() -> int:
    """Create the DB file + table if needed. Returns current row count."""
    db_dir = os.path.dirname(DUCKDB_PATH)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)
    conn = duckdb.connect(DUCKDB_PATH)
    conn.execute(CREATE_TABLE_SQL)
    count = conn.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
    conn.close()                        # release the file lock immediately
    return count


def write_trade(trade: dict, retries: int = 10, delay: float = 0.1) -> None:
    """Open → insert → close with retry for Windows file-lock bursts."""
    for attempt in range(retries):
        conn = None
        try:
            conn = duckdb.connect(DUCKDB_PATH)
            conn.execute(
                "INSERT INTO trades VALUES (?, ?, ?, ?, ?)",
                [trade["symbol"], trade["price"], trade["quantity"],
                 trade["trade_time"], trade["is_buyer_maker"]],
            )
            return                      # success — exit retry loop
        except duckdb.IOException:
            if attempt == retries - 1:
                raise
            time.sleep(delay)
        finally:
            if conn:
                conn.close()            # always release the file lock


def generate_trade(price: float) -> tuple[dict, float]:
    """Return a synthetic trade dict and the next price."""
    # Random walk: +/- up to 0.05% per tick, slight upward drift
    change_pct = random.gauss(0.00005, 0.0003)
    new_price  = round(price * (1 + change_pct), 2)
    new_price  = max(new_price, 1.0)          # floor at $1

    quantity   = round(random.expovariate(1 / 0.015), 6)  # avg ~0.015 BTC
    quantity   = max(round(quantity, 6), 0.000001)

    trade = {
        "symbol":         SYMBOL,
        "price":          new_price,
        "quantity":       quantity,
        "trade_time":     datetime.now(),
        "is_buyer_maker": random.random() < 0.5,
    }
    return trade, new_price


def print_summary() -> None:
    conn  = duckdb.connect(DUCKDB_PATH, read_only=True)
    total = conn.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
    stats = conn.execute("""
        SELECT MIN(price), MAX(price), AVG(price), SUM(quantity)
        FROM trades
    """).fetchone()
    conn.close()
    print(f"\n{'='*65}")
    print(f"  Trades in DB : {total:,}")
    print(f"  Price range  : ${stats[0]:>10,.2f}  -  ${stats[1]:,.2f}")
    print(f"  Avg price    : ${stats[2]:>10,.2f}")
    print(f"  Total volume : {stats[3]:.6f} BTC")
    print(f"{'='*65}")
    print(f"\n  Run the dashboard: streamlit run dashboard/app.py")
    print(f"  Then open:         http://localhost:8501\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka-free synthetic pipeline")
    parser.add_argument("--limit", type=int, default=None,
                        help="Stop after N trades (default: run forever)")
    parser.add_argument("--fast", action="store_true",
                        help="~10 trades/sec instead of ~1/sec")
    args = parser.parse_args()

    interval  = 0.1 if args.fast else 1.0
    existing  = ensure_db()
    price     = BASE_PRICE
    count     = 0

    mode      = "fast (~10/sec)" if args.fast else "normal (~1/sec)"
    limit_str = str(args.limit) if args.limit else "unlimited (Ctrl+C to stop)"
    print(f"[SIM] Generating synthetic BTC/USDT trades")
    print(f"[SIM] Mode: {mode}  |  Limit: {limit_str}  |  Existing rows: {existing}\n")
    print(f"{'#':<6}  {'Symbol':<10}  {'Price (USDT)':>14}  {'Qty (BTC)':>12}  {'Buyer Maker'}")
    print("-" * 65)

    try:
        while True:
            trade, price = generate_trade(price)
            write_trade(trade)          # open → insert → close (releases lock)

            count += 1
            print(
                f"{count:<6}  {trade['symbol']:<10}  "
                f"${trade['price']:>13,.2f}  {trade['quantity']:>12.6f}  "
                f"{'yes' if trade['is_buyer_maker'] else 'no'}"
            )

            if args.limit and count >= args.limit:
                print(f"\n[DONE] Reached limit of {args.limit} trades.")
                break

            time.sleep(interval)

    except KeyboardInterrupt:
        print(f"\n[STOP] Interrupted after {count} trades.")
    finally:
        print_summary()
