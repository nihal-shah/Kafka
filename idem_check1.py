from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092", "enable.idempotence": True})
print(p.list_topics(timeout=5).orig_broker_name)