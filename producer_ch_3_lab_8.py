from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092"})
def cb(err, msg):
    print("FAILED:", err) if err else print("OK", msg.partition(), msg.offset())

for i in range(100):
    p.produce("orders", key="901"+str(i), value="payment_completed", on_delivery=cb,partition=0)
p.flush()