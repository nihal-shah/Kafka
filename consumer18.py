import sys, time
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-static",
    "group.instance.id": sys.argv[1],
    "session.timeout.ms": 30000,
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
    "partition.assignment.strategy": "cooperative-sticky",
})
def on_assign(c, parts): print(time.strftime("%H:%M:%S"), "ASSIGNED", sorted(p.partition for p in parts))
def on_revoke(c, parts): print(time.strftime("%H:%M:%S"), "REVOKED ", sorted(p.partition for p in parts))
c.subscribe(["orders"], on_assign=on_assign, on_revoke=on_revoke)
while True:
    c.poll(1.0)