import json

from confluent_kafka import Consumer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "my-group",
    "auto.offset.reset": "earliest"
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])
print("consumer started and running and subscribed to orders topic")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Error: %s" % msg.error())
            continue

        value = msg.value().decode("utf-8")
        order = json.loads(value)

        print(f"Received orders: {order['quantity']} * {order['item']} from {order['user']}")

except KeyboardInterrupt:
    print("\n Stopping consumer")

finally:
    consumer.close()