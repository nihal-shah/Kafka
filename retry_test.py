import time
from confluent_kafka import Producer

p = Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "all",
    "request.timeout.ms": 3000,
    "delivery.timeout.ms": 12000,
    "retry.backoff.ms": 500,
})
def cb(err, msg):
    print(time.strftime("%H:%M:%S"), "FAILED:" if err else "OK", err or msg.offset())

print(time.strftime("%H:%M:%S"), "sending")
p.produce("orders", value="retry-demo", on_delivery=cb)
p.flush()