from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092", "acks": "all",
              "delivery.timeout.ms": 5000})
def cb(err, msg):
    print("FAILED:", err) if err else print("OK", msg.partition(), msg.offset())
p.produce("orders", key="901", value="payment_completed", on_delivery=cb)
p.flush()