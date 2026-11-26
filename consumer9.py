import threading, queue, time
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "grp-nopause",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "session.timeout.ms": 10000,
    "max.poll.interval.ms": 30000,
})
c.subscribe(["orders"])

work, finished = queue.Queue(), queue.Queue()

def worker():
    while True:
        m = work.get()
        time.sleep(40)                    # slow work, longer than the 30 s limit
        print("done", m.value())
        finished.put(m)

threading.Thread(target=worker, daemon=True).start()

busy = False
while True:
    m = c.poll(1.0)                       # always called, even while the worker is busy
    if not busy:
        if m is None or m.error():
            continue
        work.put(m)
        # c.pause(c.assignment())           # stop fetching while we work
        busy = True
    else:
        try:
            fin = finished.get_nowait()
        except queue.Empty:
            continue
        c.commit(fin, asynchronous=False)
        # c.resume(c.assignment())
        busy = False