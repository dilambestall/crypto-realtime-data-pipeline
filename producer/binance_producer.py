import json
import websocket
from kafka import KafkaProducer

KAFKA_TOPIC = "crypto_trades"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

def on_message(ws, message):
    data = json.loads(message)

    trade = {
        "symbol": data["s"],
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "trade_time": data["T"]
    }

    producer.send(KAFKA_TOPIC, trade)
    producer.flush()

    print("Sent to Kafka:", trade)


def on_error(ws, error):
    print("WebSocket error:", error)


def on_close(ws, close_status_code, close_msg):
    print("WebSocket closed")


def on_open(ws):
    print("Connected to Binance WebSocket")
    print("Sending trades to Kafka topic:", KAFKA_TOPIC)


ws = websocket.WebSocketApp(
    "wss://stream.binance.com:9443/ws/btcusdt@trade",
    on_message=on_message,
    on_error=on_error,
    on_close=on_close,
    on_open=on_open
)

ws.run_forever()