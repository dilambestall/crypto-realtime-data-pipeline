import json
from kafka import KafkaConsumer

KAFKA_TOPIC = "crypto_trades"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_deserializer=lambda message: json.loads(message.decode("utf-8")),
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="crypto-consumer-group"
)

print("Listening to Kafka topic:", KAFKA_TOPIC)

for message in consumer:
    trade = message.value
    print("Received:", trade)