"""
producer.py -- generates fake e-commerce order events and publishes them to Kafka.

=====================================================================
WHAT IS A KAFKA "PRODUCER"? (read this if you're new to Kafka)
=====================================================================
Kafka is like a postal service for data. Messages are sent into a named
mailbox called a "topic" (ours is called "orders"). A PRODUCER is any
program that sends ("publishes") messages into that topic. A CONSUMER is
any program that reads ("subscribes to") messages from that topic.

The producer and consumer never talk to each other directly -- they only
talk to Kafka. That's the whole point: you can add more producers or more
consumers later without anyone needing to know about each other. In our
pipeline, THIS script is the producer, and the PySpark job (spark/
streaming_consumer.py) is the consumer.

This script pretends to be a checkout service on an e-commerce site. Every
1-2 seconds, it invents one fake order (like someone just bought a mouse)
and publishes it as a JSON message to the "orders" topic.
=====================================================================
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

# --- Configuration ----------------------------------------------------
# "localhost:9092" matches the PLAINTEXT_HOST listener we exposed in
# docker-compose.yml -- that's the address Kafka advertises to anything
# running OUTSIDE of Docker (like this script, running directly on your
# machine).
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "orders"

# A small catalog of fake products to choose from at random.
PRODUCTS = [
    "Wireless Mouse",
    "Mechanical Keyboard",
    "USB-C Hub",
    "Laptop Stand",
    "Noise Cancelling Headphones",
    "Webcam",
    "Portable SSD",
    "Monitor Arm",
    "Bluetooth Speaker",
    "Smartwatch",
]


def create_producer() -> KafkaProducer:
    """
    Creates and returns a KafkaProducer connected to our local broker.

    Kafka only ever sends raw BYTES over the network -- it has no idea what
    a "dict" or "JSON" is. So we hand it a `value_serializer`: a function
    that converts each Python dict we send into a JSON string, then into
    UTF-8 bytes. The consumer on the other end will reverse this process
    (bytes -> JSON string -> dict) to read the data back out.
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )


def generate_fake_order() -> dict:
    """
    Builds one fake order event -- the same five fields a real checkout
    service might send: who bought what, for how much, and when.
    """
    return {
        "order_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 200)}",
        "product": random.choice(PRODUCTS),
        "amount": round(random.uniform(5.0, 300.0), 2),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def main():
    producer = create_producer()
    print(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}.")
    print(f"Publishing fake orders to topic '{KAFKA_TOPIC}' every 1-2 seconds.")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            order = generate_fake_order()

            # `key=order["product"]` -- Kafka topics are split into
            # "partitions" so multiple consumers can read in parallel.
            # Giving every message for the same product the same key
            # guarantees they all land on the same partition, so Kafka
            # never reorders events for a given product relative to each
            # other. (At our small scale this doesn't matter much, but
            # it's a standard real-world Kafka pattern worth seeing.)
            producer.send(KAFKA_TOPIC, key=order["product"], value=order)

            # flush() blocks until Kafka has actually acknowledged the
            # message, so we know for sure it wasn't silently dropped.
            producer.flush()

            print(f"Sent: {order}")
            time.sleep(random.uniform(1.0, 2.0))
    except KeyboardInterrupt:
        print("\nStopping producer.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
