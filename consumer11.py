from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-commit-last",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.subscribe(["orders"])

got = []
while len(got) < 3:
    m = c.poll(1.0)
    if m and not m.error() and m.partition() == 2:
        got.append(m)
        print("got", m.value(), "offset", m.offset())

c.commit(got[-1], asynchronous=False)   # commit ONLY the third message
print("committed only offset", got[-1].offset())
c.close()