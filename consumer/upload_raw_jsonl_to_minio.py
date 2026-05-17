import logging
import os
from pathlib import Path

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

RAW_DATA_DIR = Path(os.getenv("RAW_DATA_DIR", "data/raw"))
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "crypto-raw")
MINIO_BATCH_PREFIX = os.getenv("MINIO_BATCH_PREFIX", "batch/binance/trades")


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


def build_object_key(file_path):
    relative_path = file_path.relative_to(RAW_DATA_DIR).as_posix()
    return f"{MINIO_BATCH_PREFIX}/{relative_path}"


def upload_jsonl_files():
    ensure_bucket_exists(MINIO_BUCKET)

    files = list(RAW_DATA_DIR.rglob("*.jsonl"))

    if not files:
        logger.info("No JSONL files found under %s", RAW_DATA_DIR)
        return

    for file_path in files:
        object_key = build_object_key(file_path)

        s3.upload_file(
            Filename=str(file_path),
            Bucket=MINIO_BUCKET,
            Key=object_key,
        )

        logger.info(
            "Uploaded %s -> s3://%s/%s",
            file_path,
            MINIO_BUCKET,
            object_key
        )


if __name__ == "__main__":
    upload_jsonl_files()