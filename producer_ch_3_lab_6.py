from confluent_kafka import Producer

def cb(err, msg):
    print("FAILED:", err) if err else print("OK", msg.partition(), msg.offset())
p = Producer({"bootstrap.servers": "localhost:9092", "queue.buffering.max.messages": 10})
p.produce("orders", value="x" * 2_000_000, on_delivery=cb)
