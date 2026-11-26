import os, sys
from confluent_kafka import Consumer

mode, group = sys.argv[1], sys.argv[2]
c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": group,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.subscribe(["orders"])

while True:
    msg = c.poll(1.0)
    if msg is None or msg.error():
        continue
    v = msg.value()
    if mode == "before":
        c.commit(msg, asynchronous=False)
        if v == b"c":
            print("CRASH after commit, before processing"); os._exit(1)
        print("processed", v)
    else:
        if v == b"c":
            print("CRASH after processing, before commit"); os._exit(1)
        print("processed", v)
        c.commit(msg, asynchronous=False)