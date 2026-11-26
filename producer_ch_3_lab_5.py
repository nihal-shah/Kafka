from confluent_kafka import Producer
p= Producer({'bootstrap.servers': 'localhost:9092', 'queue.buffering.max.messages': 10})

for i in range(100):
    try:
        p.produce('orders', key='901', value='payment_completed')
    except Exception as e:
        p.poll(1)