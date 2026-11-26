import json, time
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "pay-seen-" + str(int(time.time())),
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.subscribe(["payments"])

seen = set()          # the consumer's own memory
total = 0
empty = 0
while empty < 8:
    m = c.poll(1.0)
    if m is None:
        empty += 1
        continue
    if m.error():
        continue
    e = json.loads(m.value())
    if e["payment_id"] in seen:
        print("skipping repeat:", e["payment_id"])
        continue
    seen.add(e["payment_id"])
    total += e["amount"]
c.close()
print("payments:", len(seen), " total:", total)