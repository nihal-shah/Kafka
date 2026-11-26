import time
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-stuck",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "session.timeout.ms": 10000,
    "heartbeat.interval.ms": 2000,
    "max.poll.interval.ms": 60000,
})
c.subscribe(["orders"])

while True:
    msg = c.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        print("ERROR:", msg.error())
        continue
    print("got", msg.value(), "- now sleeping 30s (simulating slow work)")
    time.sleep(70)
    c.commit(msg)