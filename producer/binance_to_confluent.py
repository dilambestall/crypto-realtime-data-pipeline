import json
import os
import signal
import sys
from datetime import datetime, timezone

from confluent_kafka import Producer
from dotenv import load_dotenv
from websocket import WebSocketApp

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("CONFLUENT_BOOTSTRAP_SERVERS")
TOPIC = os.getenv("CONFLUENT_TOPIC", "crypto_prices")
API_KEY = os.getenv("CONFLUENT_API_KEY")
API_SECRET = os.getenv("CONFLUENT_API_SECRET")

SYMBOLS = ["btcusdt", "ethusdt", "solusdt"]

BINANCE_STREAM_URL = (
    "wss://stream.binance.com:9443/stream?streams="
    + "/".join(f"{symbol}@trade" for symbol in SYMBOLS)
)

producer = Producer(
    {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
        "client.id": "crypto-python-producer",
    }
)


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
        return

    print(
        f"Delivered to topic={msg.topic()} "
        f"partition={msg.partition()} offset={msg.offset()}"
    )


def on_message(ws, message):
    payload = json.loads(message)
    trade = payload["data"]

    event = {
        "symbol": trade["s"].upper(),
        "price": float(trade["p"]),
        "volume": float(trade["q"]),
        "event_time": datetime.fromtimestamp(
            trade["T"] / 1000,
            tz=timezone.utc,
        ).isoformat(),
        "source": "binance",
    }

    producer.produce(
        TOPIC,
        key=event["symbol"],
        value=json.dumps(event),
        callback=delivery_report,
    )
    producer.poll(0)

    print(event)


def on_error(ws, error):
    print(f"WebSocket error: {error}")


def on_close(ws, close_status_code, close_msg):
    print("WebSocket closed")


def on_open(ws):
    print("Connected to Binance stream")
    print(f"Producing to Kafka topic: {TOPIC}")


def shutdown(*_):
    print("Stopping producer...")
    producer.flush(10)
    sys.exit(0)


signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)

if __name__ == "__main__":
    missing = [
        name
        for name, value in {
            "CONFLUENT_BOOTSTRAP_SERVERS": BOOTSTRAP_SERVERS,
            "CONFLUENT_API_KEY": API_KEY,
            "CONFLUENT_API_SECRET": API_SECRET,
        }.items()
        if not value
    ]

    if missing:
        raise RuntimeError(f"Missing env vars: {', '.join(missing)}")

    ws = WebSocketApp(
        BINANCE_STREAM_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )

    ws.run_forever()