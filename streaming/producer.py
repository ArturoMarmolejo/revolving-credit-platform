"""Replay payments from the source API into Kafka, one JSON event per row.

Key = payment_id, so every event of one payment goes to the same partition, in order.
Run:  python3 -m streaming.producer --since 2026-11-10T00:00:00Z --limit 2000
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

from extract.client import CreditApiClient

TOPIC = "payments.events"


def to_message(record, produced_at=None):
    """Pure function: API record -> (key bytes, value bytes). Easy to unit test."""
    body = dict(record)
    body["produced_at"] = produced_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return record["payment_id"].encode(), json.dumps(body, separators=(",", ":")).encode()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", required=True, help="send payments with updated_at after this (ISO)")
    ap.add_argument("--limit", type=int, default=2000)
    ap.add_argument("--rate", type=float, default=500, help="events per second (0 = no throttle)")
    ap.add_argument("--topic", default=TOPIC)
    a = ap.parse_args()

    from confluent_kafka import Producer   # imported here so unit tests need no Kafka library
    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
                         "enable.idempotence": True, "linger.ms": 20})
    client = CreditApiClient(os.environ.get("CREDIT_API_URL", "http://credit-api:8000"),
                             os.environ.get("CREDIT_API_KEY", "dev-key-change-me"))
    errors = []

    def on_delivery(err, msg):
        if err:
            errors.append(str(err))

    sent = 0
    for _, page in client.pages("payments", updated_since=a.since, first=1000):
        for rec in page["data"]:
            key, value = to_message(rec)
            producer.produce(a.topic, key=key, value=value, on_delivery=on_delivery)
            producer.poll(0)
            sent += 1
            if a.rate:
                time.sleep(1.0 / a.rate)
            if sent >= a.limit:
                break
        if sent >= a.limit:
            break
    producer.flush(30)
    print(f"[producer] sent {sent} events to {a.topic}, delivery errors: {len(errors)}")
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
