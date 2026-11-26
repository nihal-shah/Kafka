from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-position",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.subscribe(["orders"])

got = 0
while got < 3:
    m = c.poll(1.0)
    if m and not m.error():
        got += 1
        print("got", m.value(), "partition", m.partition(), "offset", m.offset())

print("position :", [(p.partition, p.offset) for p in c.position(c.assignment())])
print("committed:", [(p.partition, p.offset) for p in c.committed(c.assignment())])
c.close()