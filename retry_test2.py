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

p.produce("orders", value="first", on_delivery=cb)
p.flush()                                   # connection is now fully set up
print(time.strftime("%H:%M:%S"), "connected. FREEZE THE BROKERS NOW (10 s)")
time.sleep(10)
print(time.strftime("%H:%M:%S"), "sending second message")
p.produce("orders", value="second", on_delivery=cb)
p.flush()