from confluent_kafka import Consumer, TopicPartition
import time

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-commit-last",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.assign([TopicPartition("orders", 2, 0)])   # partition 2, start at offset 0

empty = 0
while empty < 3:
    m = c.poll(1.0)
    if m is None:
        empty += 1
        continue
    if m.error():
        continue
    print("got", m.value(), "partition", m.partition(), "offset", m.offset())
    time.sleep(30)
c.close()