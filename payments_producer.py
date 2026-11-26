import json
from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:9092", "acks": "all"})
events = [
    {"payment_id": "p1", "amount": 100},
    {"payment_id": "p2", "amount": 250},
    {"payment_id": "p2", "amount": 250},   # the duplicate resend
    {"payment_id": "p3", "amount": 50},
]
for e in events:
    p.produce("payments", key=e["payment_id"], value=json.dumps(e))
p.flush()
print("sent 4 messages (3 real payments, total should be 400)")