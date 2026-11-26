from confluent_kafka import Producer

p = Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "1",
    "enable.idempotence": False,
    "delivery.timeout.ms": 10000,
})

def cb(err, msg):
    print("FAILED:", err) if err else print("OK", msg.partition(), msg.offset())

p.produce("orders", key="101", value="test", on_delivery=cb)
p.flush()