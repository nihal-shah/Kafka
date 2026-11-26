from confluent_kafka import Producer
import json
for codec in ["none", "lz4"]:
    p = Producer({"bootstrap.servers": "localhost:9092",
                  "compression.type": codec, "linger.ms": 50})
    for i in range(50000):
        p.produce(f"comp-{codec}", key=str(i % 100),
                  value=json.dumps({"order_id": i, "status": "placed", "item": "pizza"}))
    p.flush()