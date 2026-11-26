from confluent_kafka import Producer, KafkaException
try:
    Producer({
        "bootstrap.servers": "localhost:9092",
        "enable.idempotence": True,
        "acks": "1",
    })
    print("ACCEPTED: the client started")
except KafkaException as e:
    print("REFUSED:", e)