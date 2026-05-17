import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto_trades")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_DATA_DIR = Path(os.getenv("RAW_DATA_DIR", "data/raw"))
RAW_CONSUMER_GROUP_ID = os.getenv(
    "RAW_CONSUMER_GROUP_ID",
    "raw-jsonl-consumer-group"
)
RAW_FILE_PREFIX = os.getenv("RAW_FILE_PREFIX", "trades")


def normalize_partition_value(value):
    value = str(value or "unknown").lower()
    return "".join(
        character if character.isalnum() or character in ("-", "_") else "_"
        for character in value
    )


def decode_message(message_value):
    return json.loads(message_value.decode("utf-8"))


def get_trade_datetime(trade):
    trade_time = trade.get("trade_time")
    if trade_time is None:
        return datetime.now(timezone.utc)

    try:
        return datetime.fromtimestamp(float(trade_time) / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OSError) as error:
        logger.warning("Invalid trade_time value, using current UTC time: %s", error)
        return datetime.now(timezone.utc)


def get_raw_file_path(trade):
    trade_datetime = get_trade_datetime(trade)
    trade_date = trade_datetime.strftime("%Y-%m-%d")
    trade_hour = trade_datetime.strftime("%H")
    symbol = normalize_partition_value(trade.get("symbol"))

    return (
        RAW_DATA_DIR
        / f"symbol={symbol}"
        / f"date={trade_date}"
        / f"{RAW_FILE_PREFIX}_{trade_date}_{trade_hour}.jsonl"
    )


def append_jsonl(file_path, record):
    file_path.parent.mkdir(parents=True, exist_ok=True)

    with file_path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False, sort_keys=True))
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())


def build_consumer():
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset="latest",
        enable_auto_commit=False,
        group_id=RAW_CONSUMER_GROUP_ID
    )


def main():
    consumer = build_consumer()

    logger.info("Listening to Kafka topic: %s", KAFKA_TOPIC)
    logger.info("Writing raw JSONL files under: %s", RAW_DATA_DIR)

    for message in consumer:
        try:
            trade = decode_message(message.value)
            file_path = get_raw_file_path(trade)

            append_jsonl(file_path, trade)
            consumer.commit()

            logger.info(
                "Wrote Kafka message to %s | partition=%s offset=%s",
                file_path,
                message.partition,
                message.offset
            )

        except json.JSONDecodeError as error:
            logger.error("Invalid JSON message from Kafka: %s", error)
            consumer.commit()
        except Exception as error:
            logger.exception("Failed to write Kafka message to raw JSONL: %s", error)


if __name__ == "__main__":
    main()
