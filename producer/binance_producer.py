import json
import logging
import os
import time

import websocket
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "crypto.trades.raw")
BINANCE_STREAM_URL = os.getenv(
    "BINANCE_STREAM_URL",
    "wss://stream.binance.com:9443/ws/btcusdt@trade"
)
BINANCE_STREAM_NAME = os.getenv("BINANCE_STREAM_NAME", "btcusdt@trade")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda value: value.encode("utf-8")
)


def on_message(ws, message):
    try:
        raw_data = json.loads(message)

        event = {
            "source": "binance",
            "stream": BINANCE_STREAM_NAME,
            "ingest_time": int(time.time() * 1000),
            "raw": raw_data
        }

        symbol = raw_data.get("s", "UNKNOWN")

        producer.send(
            KAFKA_RAW_TOPIC,
            key=symbol,
            value=event
        )

        logger.info(
            "Sent raw trade to Kafka topic=%s symbol=%s",
            KAFKA_RAW_TOPIC,
            symbol
        )

    except json.JSONDecodeError as error:
        logger.error("Invalid JSON message from Binance: %s", error)
    except Exception as error:
        logger.exception("Failed to process Binance message: %s", error)


def on_error(ws, error):
    logger.error("WebSocket error: %s", error)


def on_close(ws, close_status_code, close_msg):
    logger.warning("WebSocket closed: %s %s", close_status_code, close_msg)


def on_open(ws):
    logger.info("Connected to Binance WebSocket")
    logger.info("Sending raw trades to Kafka topic: %s", KAFKA_RAW_TOPIC)


ws = websocket.WebSocketApp(
    BINANCE_STREAM_URL,
    on_message=on_message,
    on_error=on_error,
    on_close=on_close,
    on_open=on_open
)

ws.run_forever()