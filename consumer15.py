from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-bigfetch",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "max.partition.fetch.bytes": 1024,    # only 1 KB per partition per fetch
})
c.subscribe(["bigtopic"])

empty = 0
while empty < 10:
    m = c.poll(1.0)
    if m is None:
        empty += 1
        continue
    if m.error():
        print("ERROR:", m.error()); continue
    print("got key", m.key(), "size", len(m.value()))
c.close()