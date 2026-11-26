import time
from confluent_kafka import Consumer

def on_assign(c, parts):
    print("ASSIGNED, raw list:", parts)

def on_revoke(c, parts):
    print("REVOKED, raw list:", parts)

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-callback-demo",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
})
c.subscribe(["orders"], on_assign=on_assign, on_revoke=on_revoke)

try:
    while True:
        c.poll(1.0)
finally:
    c.close()