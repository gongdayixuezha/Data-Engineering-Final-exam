"""
producer.py — Kafka Producer for IoT Sensor Events
Part 2 of the XICS404 final exam.

Generates realistic sensor readings (temperature, humidity, pressure)
and publishes them to the sensor-events Kafka topic.

Usage:
    python src/producer.py --count 200 --rate 10 --source site-A-rack-12
"""

import argparse
import json
import random
import time
import sys
import signal
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError

# ---------------------------------------------------------------------------
# Configuration constants — adjust as needed
# ---------------------------------------------------------------------------
BOOTSTRAP_SERVERS = ["localhost:9092", "localhost:9094", "localhost:9096"]
TOPIC = "sensor-events"

# Physical plausibility ranges used in Session 2 / 3
VALID_RANGES = {
    "temperature": (15.0, 45.0),   # °C
    "humidity":    (30.0, 95.0),   # %
    "pressure":    (980.0, 1040.0), # hPa
}

UNITS = {
    "temperature": "C",
    "humidity":    "%",
    "pressure":    "hPa",
}

# Anomaly thresholds — independent of VALID_RANGES, for out-of-band spikes
ANOMALY_THRESHOLDS = {
    "temperature": (15.0, 45.0),
    "humidity":    (30.0, 95.0),
    "pressure":    (980.0, 1040.0),
}


def build_producer() -> KafkaProducer:
    """Create a KafkaProducer with the reliability settings required by the exam."""
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=5,
        batch_size=16384,
    )


def generate_reading(sensor_type: str, source: str, force_anomaly: bool = False) -> dict:
    """
    Generate one sensor reading.

    Parameters
    ----------
    sensor_type : str
        One of 'temperature', 'humidity', 'pressure'.
    source : str
        Site / rack identifier, e.g. 'site-A-rack-12'.
    force_anomaly : bool
        If True, generate a value clearly outside the valid range.
    """
    lo, hi = VALID_RANGES[sensor_type]
    if force_anomaly:
        # Produce an out-of-threshold value
        value = round(random.uniform(hi * 1.05, hi * 1.3), 2)
        anomaly = True
    else:
        value = round(random.uniform(lo, hi), 2)
        # Check against anomaly thresholds
        alo, ahi = ANOMALY_THRESHOLDS[sensor_type]
        anomaly = value < alo or value > ahi

    return {
        "sensor": sensor_type,
        "value": value,
        "unit": UNITS[sensor_type],
        "timestamp": int(time.time() * 1000),
        "source": source,
        "anomaly": anomaly,
    }


def parse_args():
    parser = argparse.ArgumentParser(description="IoT Sensor Event Producer")
    parser.add_argument(
        "--count", type=int, default=200,
        help="Number of events to produce (default: 200)"
    )
    parser.add_argument(
        "--rate", type=int, default=10,
        help="Events per second (default: 10)"
    )
    parser.add_argument(
        "--source", type=str, default="site-A-rack-12",
        help="Site identifier (default: site-A-rack-12)"
    )
    parser.add_argument(
        "--anomaly-rate", type=float, default=0.10,
        help="Fraction of messages that are anomalies (default: 0.10)"
    )
    return parser.parse_args()


def main():
    args = parse_args()
    producer = build_producer()

    sensor_types = ["temperature", "humidity", "pressure"]
    produced = 0
    anomalies = 0

    # Graceful shutdown on Ctrl-C
    running = True

    def _shutdown(signum, frame):
        nonlocal running
        running = False
        print("\n[INFO] Shutdown signal received — flushing remaining messages...")

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    sleep_interval = 1.0 / args.rate if args.rate > 0 else 0.1

    try:
        while running and produced < args.count:
            # Round-robin across sensor types
            s_type = sensor_types[produced % len(sensor_types)]
            force = random.random() < args.anomaly_rate
            msg = generate_reading(s_type, args.source, force_anomaly=force)

            if msg["anomaly"]:
                anomalies += 1

            # Key = sensor type → guarantees ordering per partition
            future = producer.send(TOPIC, key=s_type, value=msg)
            try:
                future.get(timeout=10)
            except KafkaError as exc:
                print(f"[ERROR] Failed to send message: {exc}", file=sys.stderr)

            produced += 1

            if produced % 50 == 0:
                print(f"[INFO] Sent {produced}/{args.count} messages "
                      f"({anomalies} anomalies so far)")

            time.sleep(sleep_interval)

    except Exception as exc:
        print(f"[FATAL] Producer error: {exc}", file=sys.stderr)
    finally:
        producer.flush()
        producer.close()
        print(f"[DONE] Producer finished. Total: {produced}, Anomalies: {anomalies}")


if __name__ == "__main__":
    main()
