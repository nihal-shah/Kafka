import sys, time
from confluent_kafka import Consumer

n = int(sys.argv[1])
c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-batch-" + str(n),
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "session.timeout.ms": 10000,
    "max.poll.interval.ms": 30000,
})
c.subscribe(["orders"])

while True:
    msgs = c.consume(num_messages=n, timeout=1.0)
    for m in msgs:
        if m.error():
            print("ERROR:", m.error()); continue
        time.sleep(6)                      # 6 s of "work" per message
        print("done", m.value())
    if msgs:
        try:
            c.commit(asynchronous=False)
        except Exception as e:
            print("COMMIT FAILED:", e)