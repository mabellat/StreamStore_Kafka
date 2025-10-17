import json
import uuid

from confluent_kafka import Consumer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-tracker",
    "auto.offset.reset": "earliest",
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])

print("Consumer is running and subscribed to orders topic")


try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        #success case
        msg = msg.value().decode("utf-8")
        order = json.loads(msg)
        print(f"Received order: {order['quantity']}")
except KeyboardInterrupt:
    print("\n Stopping consumer")

finally:
    consumer.close()
