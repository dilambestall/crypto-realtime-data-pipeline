import json
import logging
import os

from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "crypto.trades.raw")
KAFKA_CLEANED_TOPIC = os.getenv("KAFKA_CLEANED_TOPIC", "crypto.trades.cleaned")
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "crypto.trades.dlq")

consumer = KafkaConsumer(
    KAFKA_RAW_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    group_id="trade-processor",
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda value: value.encode("utf-8")
)


def clean_trade(event):
    if "raw" not in event:
        raise ValueError("Missing raw payload")

    raw = event["raw"]

    required_fields = ["s", "t", "p", "q", "E", "T", "m"]
    for field in required_fields:
        if field not in raw:
            raise ValueError(f"Missing required field: {field}")

    return {
        "source": event.get("source", "unknown"),
        "stream": event.get("stream", "unknown"),
        "symbol": raw["s"],
        "trade_id": raw["t"],
        "price": float(raw["p"]),
        "quantity": float(raw["q"]),
        "event_time": raw["E"],
        "trade_time": raw["T"],
        "ingest_time": event.get("ingest_time"),
        "is_buyer_maker": raw["m"]
    }


logger.info("Reading from topic: %s", KAFKA_RAW_TOPIC)
logger.info("Writing cleaned trades to topic: %s", KAFKA_CLEANED_TOPIC)
logger.info("Writing bad messages to topic: %s", KAFKA_DLQ_TOPIC)

for message in consumer:
    event = message.value

    try:
        cleaned = clean_trade(event)
        symbol = cleaned["symbol"]

        producer.send(
            KAFKA_CLEANED_TOPIC,
            key=symbol,
            value=cleaned
        )

        logger.info(
            "Sent cleaned trade symbol=%s price=%s quantity=%s",
            symbol,
            cleaned["price"],
            cleaned["quantity"]
        )

    except Exception as error:
        dlq_event = {
            "error": str(error),
            "source_topic": KAFKA_RAW_TOPIC,
            "original_message": event
        }

        producer.send(
            KAFKA_DLQ_TOPIC,
            key="error",
            value=dlq_event
        )

        logger.error("Sent bad message to DLQ: %s", error)