import time
from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:9092"})
for i in range(120):
    for part in (0, 1, 2):
        p.produce("orders", value=str(i), partition=part)
    p.poll(0)
    time.sleep(1)
p.flush()