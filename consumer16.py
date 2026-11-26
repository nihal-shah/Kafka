import sys, time
from confluent_kafka import Consumer

strategy = sys.argv[1]            # range  or  cooperative-sticky
name = sys.argv[2]                # a label, e.g. A or B

def on_assign(c, parts):
    print(time.strftime("%H:%M:%S"), name, "ASSIGNED:", sorted(p.partition for p in parts))

def on_revoke(c, parts):
    print(time.strftime("%H:%M:%S"), name, "REVOKED :", sorted(p.partition for p in parts))

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-rebal-" + strategy,
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
    "partition.assignment.strategy": strategy,
})
c.subscribe(["orders"], on_assign=on_assign, on_revoke=on_revoke)

try:
    while True:
        c.poll(1.0)
finally:
    c.close()