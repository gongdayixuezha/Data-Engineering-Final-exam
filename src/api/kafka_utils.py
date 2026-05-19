"""
kafka_utils.py — Kafka helper functions for the REST API.
Part 5 of the XICS404 final exam.
"""

import json
from kafka import KafkaProducer, KafkaConsumer


BOOTSTRAP_SERVERS = ["localhost:9092", "localhost:9094", "localhost:9096"]
TOPIC = "sensor-events"

VALID_SENSOR_TYPES = {"temperature", "humidity", "pressure"}


def get_producer() -> KafkaProducer:
    """Return a configured KafkaProducer singleton."""
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
        max_in_flight_requests_per_connection=1,
    )


def get_latest_reading(sensor_type: str) -> dict | None:
    """
    Consume the latest reading for a given sensor_type from Kafka.
    Uses a short-lived consumer that seeks to the end and reads one message.
    """
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            auto_offset_reset="latest",
            enable_auto_commit=False,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=5000,
        )
        # Find the partition for this sensor type
        partitions = consumer.partitions_for_topic(TOPIC)
        if not partitions:
            consumer.close()
            return None

        # Assign all partitions, seek to end
        tp = [
            KafkaConsumer._partition_to_tp(TOPIC, p)
            for p in sorted(partitions)
        ]
        consumer.assign(tp)
        consumer.seek_to_end()

        # Poll for the latest few messages, looking for the right sensor type
        for _ in range(10):
            batch = consumer.poll(timeout_ms=1000, max_records=10)
            for tp_obj, messages in batch.items():
                for msg in reversed(messages):
                    data = msg.value
                    if data.get("sensor") == sensor_type:
                        consumer.close()
                        return data
        consumer.close()
        return None
    except Exception:
        return None


def publish_reading(msg: dict) -> bool:
    """Publish a single reading to Kafka. Returns True on success."""
    try:
        sensor = msg.get("sensor", "")
        producer = get_producer()
        future = producer.send(TOPIC, key=sensor, value=msg)
        future.get(timeout=10)
        producer.flush()
        return True
    except Exception:
        return False
