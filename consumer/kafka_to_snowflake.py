import json
import logging
import os

import snowflake.connector
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_CLEANED_TOPIC = os.getenv("KAFKA_CLEANED_TOPIC", "crypto.trades.cleaned")

SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "CRYPTO_DB")
SNOWFLAKE_CLEANED_SCHEMA = os.getenv("SNOWFLAKE_CLEANED_SCHEMA", "CLEANED")

consumer = KafkaConsumer(
    KAFKA_CLEANED_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    group_id="snowflake-cleaned-loader",
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

conn = snowflake.connector.connect(
    user=SNOWFLAKE_USER,
    password=SNOWFLAKE_PASSWORD,
    account=SNOWFLAKE_ACCOUNT,
    warehouse=SNOWFLAKE_WAREHOUSE,
    database=SNOWFLAKE_DATABASE
)

cursor = conn.cursor()

cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {SNOWFLAKE_CLEANED_SCHEMA}")
cursor.execute(f"USE SCHEMA {SNOWFLAKE_CLEANED_SCHEMA}")

cursor.execute("""
CREATE TABLE IF NOT EXISTS CRYPTO_TRADES_CLEANED (
    SOURCE STRING,
    STREAM STRING,
    SYMBOL STRING,
    TRADE_ID NUMBER,
    PRICE FLOAT,
    QUANTITY FLOAT,
    EVENT_TIME NUMBER,
    TRADE_TIME NUMBER,
    INGEST_TIME NUMBER,
    IS_BUYER_MAKER BOOLEAN
)
""")

insert_sql = """
INSERT INTO CRYPTO_TRADES_CLEANED (
    SOURCE,
    STREAM,
    SYMBOL,
    TRADE_ID,
    PRICE,
    QUANTITY,
    EVENT_TIME,
    TRADE_TIME,
    INGEST_TIME,
    IS_BUYER_MAKER
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

logger.info("Reading cleaned trades from Kafka topic: %s", KAFKA_CLEANED_TOPIC)
logger.info(
    "Writing cleaned trades to Snowflake table: %s.%s.CRYPTO_TRADES_CLEANED",
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_CLEANED_SCHEMA
)

try:
    for message in consumer:
        trade = message.value

        cursor.execute(insert_sql, (
            trade["source"],
            trade["stream"],
            trade["symbol"],
            trade["trade_id"],
            trade["price"],
            trade["quantity"],
            trade["event_time"],
            trade["trade_time"],
            trade["ingest_time"],
            trade["is_buyer_maker"]
        ))

        conn.commit()

        logger.info(
            "Inserted trade into Snowflake symbol=%s price=%s quantity=%s",
            trade["symbol"],
            trade["price"],
            trade["quantity"]
        )

except KeyboardInterrupt:
    logger.info("Stopping Snowflake consumer")

finally:
    cursor.close()
    conn.close()
    consumer.close()