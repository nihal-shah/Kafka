from confluent_kafka import Producer
import json

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 10,
})

def on_delivery(err, msg):
    if err:
        print(f"FAILED: {err}")
    else:
        print(f"Delivered key={msg.key().decode()} "
              f"partition={msg.partition()} offset={msg.offset()}")

orders = [
    {"order_id": 101, "status": "placed"},
    {"order_id": 102, "status": "placed"},
    {"order_id": 101, "status": "paid"},
]

for order in orders:
    producer.produce(
        topic="orders",
        key=str(order["order_id"]),
        value=json.dumps(order),
        on_delivery=on_delivery,
    )

producer.flush()