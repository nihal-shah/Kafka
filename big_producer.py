from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092"})
p.produce("bigtopic", key="1", value="x" * 200_000)   # about 200 KB
p.produce("bigtopic", key="2", value="small")
p.flush()
print("sent")