import json
import os

from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPICS = {
    "1": ("Raw trades", os.getenv("KAFKA_RAW_TOPIC", "crypto.trades.raw")),
    "2": ("Cleaned trades", os.getenv("KAFKA_CLEANED_TOPIC", "crypto.trades.cleaned")),
    "3": ("Dead-letter queue", os.getenv("KAFKA_DLQ_TOPIC", "crypto.trades.dlq")),
}


def choose_topic():
    print("Choose Kafka topic to read:")
    for key, (label, topic) in TOPICS.items():
        print(f"{key}. {label}: {topic}")

    choice = input("Enter choice number: ").strip()

    if choice not in TOPICS:
        print("Invalid choice, defaulting to raw trades.")
        choice = "1"

    return TOPICS[choice][1]


KAFKA_TOPIC = choose_topic()

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    group_id=f"debug-kafka-consumer-{KAFKA_TOPIC}",
    auto_offset_reset="latest",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

print(f"Reading from Kafka topic: {KAFKA_TOPIC}")

for message in consumer:
    print(json.dumps(message.value, indent=2))