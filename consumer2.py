from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    # "group.id": "ch4-group-2-new",
    "group.id": "grp-recover",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.subscribe(["orders"])

try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("ERROR:", msg.error())
            continue
        print(f"partition={msg.partition()} offset={msg.offset()} "
              f"key={msg.key()} value={msg.value()}")   # "processing"
        c.commit(msg)                                    # save the bookmark
finally:
    c.close()