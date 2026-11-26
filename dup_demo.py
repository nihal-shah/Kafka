from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:9092", "acks": "all"})
p.produce("orders", key="55", value="payment_completed_56")
p.flush()
print("first send done")
# Pretend the callback said FAILED, so the app resends:
p.produce("orders", key="55", value="payment_completed_56")
p.flush()
print("resent")