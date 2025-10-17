import json
import uuid

from confluent_kafka import Producer

producer_config = {'bootstrap.servers': 'localhost:9092'}

producer = Producer(producer_config)

# need to prepare an event to publish

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivery successful: {msg.value().decode("utf-8")}")
        # can also
order = {
    "order_id": str(uuid.uuid4()),
    "user": "manoj",
    "item": "mushroom pizza",
    "quantity": 5
}

# This is a json obj, need to convert it into kafka compatible format i.e., bytes

value = json.dumps(order).encode("utf-8") # json->json-string --> encoded bytes

producer.produce("orders", value, callback=delivery_report) # If topic not created, it will create implicitly
producer.flush() # bp --> kafka producer buffers instead of sending individual events