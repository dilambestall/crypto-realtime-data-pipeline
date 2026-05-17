import json
import logging
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "crypto.trades.raw")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "crypto-raw")

consumer = KafkaConsumer(
    KAFKA_RAW_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    group_id="minio-raw-archiver",
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

s3 = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
)


def ensure_bucket_exists(bucket_name):
    try:
        s3.head_bucket(Bucket=bucket_name)
    except ClientError:
        s3.create_bucket(Bucket=bucket_name)
        logger.info("Created MinIO bucket: %s", bucket_name)


def build_object_key(event):
    ingest_time = event.get("ingest_time")
    now = datetime.now(timezone.utc)
    symbol = event.get("raw", {}).get("s", "UNKNOWN")

    return (
        f"realtime/binance/trades/"
        f"symbol={symbol}/"
        f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"hour={now.hour:02d}/"
        f"{ingest_time}.json"
    )


ensure_bucket_exists(MINIO_BUCKET)

logger.info("Reading raw trades from Kafka topic: %s", KAFKA_RAW_TOPIC)
logger.info("Archiving raw trades to MinIO bucket: %s", MINIO_BUCKET)

for message in consumer:
    event = message.value
    object_key = build_object_key(event)

    s3.put_object(
        Bucket=MINIO_BUCKET,
        Key=object_key,
        Body=json.dumps(event).encode("utf-8"),
        ContentType="application/json"
    )

    logger.info("Archived raw event to s3://%s/%s", MINIO_BUCKET, object_key)