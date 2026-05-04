import json
import os
import sys
import time

import websocket
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto-trades")
BINANCE_WS_URL = os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443/ws/btcusdt@trade")

_producer = None


def get_producer(retries: int = 10, delay: float = 3.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            p = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=5,
                acks="all",
            )
            print(f"Connected to Kafka at {KAFKA_BROKER}")
            return p
        except NoBrokersAvailable:
            print(f"Kafka not ready (attempt {attempt}/{retries}), retrying in {delay}s...")
            time.sleep(delay)
    print("ERROR: Could not connect to Kafka after retries. Is docker-compose up?")
    sys.exit(1)


def on_message(ws, message: str) -> None:
    data = json.loads(message)
    trade = {
        "symbol": data["s"],
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "trade_time": data["T"],
        "is_buyer_maker": data["m"],
    }
    _producer.send(KAFKA_TOPIC, trade)
    print(f"[{KAFKA_TOPIC}] {trade['symbol']} @ ${trade['price']:,.2f}  qty={trade['quantity']}")


def on_error(ws, error) -> None:
    print(f"WebSocket error: {error}")


def on_close(ws, close_status_code, close_msg) -> None:
    print(f"WebSocket closed (code={close_status_code})")


def on_open(ws) -> None:
    print(f"WebSocket connected: {BINANCE_WS_URL}")


if __name__ == "__main__":
    _producer = get_producer()
    ws_app = websocket.WebSocketApp(
        BINANCE_WS_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )
    try:
        ws_app.run_forever(reconnect=5)
    except KeyboardInterrupt:
        print("\nStopping producer.")
    finally:
        _producer.flush()
        _producer.close()
