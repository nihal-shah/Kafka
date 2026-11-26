import time
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-pause-demo",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.subscribe(["orders"])

while True:                                   # wait for the first message
    m = c.poll(1.0)
    if m and not m.error():
        break
print("first message:", m.value())
print("assignment:", c.assignment())

c.pause(c.assignment())
print("--- PAUSED: calling poll() for 10 s ---")
end = time.time() + 10
while time.time() < end:
    m = c.poll(1.0)
    print("poll returned:", m.value() if m else None)

c.resume(c.assignment())
print("--- RESUMED ---")
for _ in range(10):
    m = c.poll(1.0)
    print("poll returned:", m.value() if m else None)
c.close()