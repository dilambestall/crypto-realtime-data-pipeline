import json
import os
from datetime import datetime

from dotenv import load_dotenv
from kafka import KafkaConsumer
import snowflake.connector

load_dotenv()

KAFKA_TOPIC = "crypto_trades"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_deserializer=lambda message: json.loads(message.decode("utf-8")),
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="snowflake-consumer-group"
)

conn = snowflake.connector.connect(
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    account=os.getenv("SNOWFLAKE_ACCOUNT"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
    database=os.getenv("SNOWFLAKE_DATABASE"),
    schema=os.getenv("SNOWFLAKE_SCHEMA")
)

cursor = conn.cursor()

print("Listening Kafka and inserting into Snowflake...")

for message in consumer:
    trade = message.value

    trade_time = datetime.fromtimestamp(trade["trade_time"] / 1000)

    cursor.execute(
        """
        INSERT INTO TRADES (SYMBOL, PRICE, QUANTITY, TRADE_TIME)
        VALUES (%s, %s, %s, %s)
        """,
        (
            trade["symbol"],
            trade["price"],
            trade["quantity"],
            trade_time
        )
    )

    print("Inserted into Snowflake:", trade)