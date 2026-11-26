import sys, time
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-fetch-" + sys.argv[1],
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
    "fetch.min.bytes": int(sys.argv[2]),
    "fetch.wait.max.ms": 5000,
})
c.subscribe(["orders"])

print("waiting for messages... (send one from the producer)")
while True:
    m = c.poll(1.0)
    if m and not m.error():
        print(time.strftime("%H:%M:%S"), "got", m.value())