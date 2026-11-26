import sys
from confluent_kafka import Producer

p = Producer({
    "bootstrap.servers": "localhost:9092",
    "transactional.id": "demo-txn-1",
})
p.init_transactions()
p.begin_transaction()
p.produce("txn-topic", value="inside-" + sys.argv[1])
p.flush()
if sys.argv[1] == "commit":
    p.commit_transaction()
else:
    p.abort_transaction()
print("done:", sys.argv[1])