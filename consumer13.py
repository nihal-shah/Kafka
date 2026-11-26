from confluent_kafka import Consumer, TopicPartition

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-seek",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.assign([TopicPartition("orders", 2, 0)])

def read(label, limit=10):
    print("---", label)
    empty = 0
    while empty < 2:
        m = c.poll(1.0)
        if m is None:
            empty += 1
            continue
        if m.error():
            continue
        print("got", m.value(), "offset", m.offset())

read("first pass")
c.seek(TopicPartition("orders", 2, 1))   # jump to offset 1
read("after seek to offset 1")
c.commit(asynchronous=False)   # no argument: commits the current position
c.close()