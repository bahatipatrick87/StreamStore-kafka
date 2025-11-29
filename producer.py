import argparse
import json
import os
import uuid

from confluent_kafka import Producer


def build_producer() -> Producer:
    """Create a Kafka producer using env overrides when available."""
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    return Producer({"bootstrap.servers": servers})


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
        return

    print(f"Delivered: {msg.value().decode('utf-8')}")
    print(
        f"Delivered: {msg.topic()}:partition={msg.partition()}:at offset={msg.offset()}"
    )


def build_order(user: str, item: str, quantity: int) -> dict:
    return {
        "order_id": str(uuid.uuid4()),
        "user": user,
        "item": item,
        "quantity": quantity,
    }


def main():
    parser = argparse.ArgumentParser(description="Send a single order event")
    parser.add_argument("--user", default="kibinda")
    parser.add_argument("--item", default="pasta")
    parser.add_argument("--quantity", type=int, default=5)
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "orders"))
    args = parser.parse_args()

    producer = build_producer()
    value = json.dumps(build_order(args.user, args.item, args.quantity)).encode("utf-8")
    producer.produce(topic=args.topic, value=value, callback=delivery_report)
    producer.flush()


if __name__ == "__main__":
    main()
