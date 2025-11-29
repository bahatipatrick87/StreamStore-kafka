import json
import os
import sys
import time

from confluent_kafka import Consumer, KafkaException


def build_consumer() -> Consumer:
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    group_id = os.getenv("KAFKA_GROUP_ID", "order-tracker")
    return Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
        }
    )


def main():
    topic = os.getenv("KAFKA_TOPIC", "orders")
    consumer = build_consumer()
    consumer.subscribe([topic])
    print(f"Consumer subscribed to topic '{topic}'")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                raise KafkaException(msg.error())

            order = json.loads(msg.value().decode("utf-8"))
            print(
                f"Received order: {order['quantity']} x {order['item']} from {order['user']}"
            )

    except KeyboardInterrupt:
        print("\nStopping consumer")
    except KafkaException as exc:
        print(f"Kafka error: {exc}", file=sys.stderr)
        time.sleep(1.0)
        raise
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
