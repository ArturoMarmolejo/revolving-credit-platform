"""Replay payments from the source API into Kafka, one JSON event per row.

Key = payment_id, so every event of one payment goes to the same partition, in order.
The producer remembers how far it got (saved in the control table), so a daily run
sends only what is new. Each auto run also re-reads a lookback window before that position,
because an event can carry an older updated_at than the newest one already sent (for example a
reversal stamped 2 hours after its payment). Re-sending is harmless: the stream MERGE ignores repeats.

  python3 -m streaming.producer --since auto --limit 1000000 --rate 0
  python3 -m streaming.producer --since 2026-11-10T00:00:00Z --limit 2000
  python3 -m streaming.producer --set-position "2026-11-17 22:09:32"   # one-time seed
"""
import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from extract.control import make_control

TOPIC = "payments.events"
SOURCE, RESOURCE = "kafka-publisher", "payments"
ISO = "%Y-%m-%dT%H:%M:%SZ"


def to_message(record, produced_at=None):
    """Pure function: API record -> (key bytes, value bytes). Easy to unit test."""
    body = dict(record)
    body["produced_at"] = produced_at or datetime.now(timezone.utc).strftime(ISO)
    return record["payment_id"].encode(), json.dumps(body, separators=(",", ":")).encode()


def normalize(ts):
    """'2026-11-17 22:09:32' or '2026-11-17T22:09:32Z' -> '2026-11-17T22:09:32Z'."""
    ts = ts.strip().replace(" ", "T")
    return ts if ts.endswith("Z") else ts + "Z"


def resolve_since(arg, saved):
    """'auto' means: continue from the saved position. Anything else is used as given."""
    if arg != "auto":
        return arg
    if not saved or saved < "2000":     # nothing saved yet (or the control table's default)
        raise ValueError("no saved position yet: seed it with --set-position or pass --since")
    return saved


def with_lookback(position, hours):
    """Start `hours` before the position, to catch events that arrive with an older updated_at."""
    return (datetime.strptime(position, ISO) - timedelta(hours=hours)).strftime(ISO)


def next_position(newest, hit_limit):
    """Where the next run starts. If we stopped because of --limit, other rows may share
    the same second, so step back 1 second (re-sending is safe: the stream MERGE is idempotent)."""
    if not hit_limit:
        return newest
    return (datetime.strptime(newest, ISO) - timedelta(seconds=1)).strftime(ISO)


def forward(candidate, saved):
    """The saved position only ever moves forward."""
    if not saved or saved < "2000" or candidate > saved:
        return candidate
    return saved


def save_position(control, position, rows, pages):
    control.start(SOURCE, RESOURCE, str(uuid.uuid4()))
    control.finish(SOURCE, RESOURCE, "SUCCESS", position, rows, pages, 0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="auto",
                    help="ISO time, or 'auto' = continue from the saved position (default)")
    ap.add_argument("--set-position", help="save this time as the position and exit (one-time seed)")
    ap.add_argument("--lookback-hours", type=float, default=24,
                    help="with --since auto, also re-read this many hours before the saved position")
    ap.add_argument("--limit", type=int, default=2000)
    ap.add_argument("--rate", type=float, default=500, help="events per second (0 = no throttle)")
    ap.add_argument("--topic", default=TOPIC)
    a = ap.parse_args()

    control = make_control(os.environ.get("CONTROL_DSN", "/tmp/control.db"))

    if a.set_position:
        pos = normalize(a.set_position)
        save_position(control, pos, 0, 0)
        print(f"[producer] position set to {pos}")
        return

    saved = control.get(SOURCE, RESOURCE)[0]
    try:
        since = resolve_since(a.since, saved)
    except ValueError as e:
        print(f"[producer] {e}")
        sys.exit(2)
    if a.since == "auto":
        since = with_lookback(since, a.lookback_hours)

    from confluent_kafka import Producer   # imported here so unit tests need no Kafka library
    from extract.client import CreditApiClient
    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
                         "enable.idempotence": True, "linger.ms": 20})
    client = CreditApiClient(os.environ.get("CREDIT_API_URL", "http://credit-api:8000"),
                             os.environ.get("CREDIT_API_KEY", "dev-key-change-me"))
    errors = []

    def on_delivery(err, msg):
        if err:
            errors.append(str(err))

    sent, pages, newest, hit_limit = 0, 0, None, False
    for _, page in client.pages("payments", updated_since=since, first=1000):
        pages += 1
        for rec in page["data"]:
            key, value = to_message(rec)
            producer.produce(a.topic, key=key, value=value, on_delivery=on_delivery)
            producer.poll(0)
            sent += 1
            if newest is None or rec["updated_at"] > newest:
                newest = rec["updated_at"]
            if a.rate:
                time.sleep(1.0 / a.rate)
            if sent >= a.limit:
                hit_limit = True
                break
        if hit_limit:
            break
    producer.flush(30)

    position = saved or since
    if not errors and newest:
        position = forward(next_position(newest, hit_limit), saved)
        save_position(control, position, sent, pages)    # moves forward only after success
    print(f"[producer] read from {since}: sent {sent} events to {a.topic}, delivery errors: {len(errors)}, "
          f"position -> {position}")
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
