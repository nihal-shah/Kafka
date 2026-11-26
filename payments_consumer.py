import os, sys, json, sqlite3, time
from confluent_kafka import Consumer

mode = sys.argv[1]
if os.path.exists(mode + ".db"):
    os.remove(mode + ".db")
db = sqlite3.connect(mode + ".db")

if mode == "naive":
    db.execute("CREATE TABLE payments (payment_id TEXT, amount INTEGER)")
    sql = "INSERT INTO payments VALUES (?, ?)"
else:
    db.execute("CREATE TABLE payments (payment_id TEXT PRIMARY KEY, amount INTEGER)")
    sql = "INSERT OR IGNORE INTO payments VALUES (?, ?)"

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "pay-" + mode + "-" + str(int(time.time())),   # new group each run
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.subscribe(["payments"])

empty = 0
while empty < 8:
    m = c.poll(1.0)
    if m is None:
        empty += 1
        continue
    if m.error():
        continue
    e = json.loads(m.value())
    db.execute(sql, (e["payment_id"], e["amount"]))
    db.commit()
c.close()

rows, total = db.execute("SELECT COUNT(*), SUM(amount) FROM payments").fetchone()
print(mode, "-> rows:", rows, " total:", total)