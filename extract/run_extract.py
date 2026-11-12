"""Incremental extract: API -> raw JSON pages in Bronze, driven by a watermark control table."""
import argparse
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone

from extract.client import CreditApiClient
from extract.control import make_control
from extract.sinks import make_sink

RESOURCES = ["accounts", "statements", "payments", "financing-plans"]


def extract_resource(client, sink, control, resource, run_id, source="credit-api", first=5000):
    wm_in, quarantined = control.get(source, resource)
    if quarantined:
        print(f"[{resource}] quarantined, skipping")
        return {"resource": resource, "status": "SKIPPED", "rows": 0}
    control.start(source, resource, run_id)
    load_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    wm_slug = wm_in.replace(":", "").replace("-", "")
    rows, pages, max_ts = 0, 0, wm_in
    retries_before = client.retries_used
    try:
        for cursor, body in client.pages(resource, updated_since=wm_in, first=first):
            key = hashlib.sha1((cursor or "first").encode()).hexdigest()[:12]
            envelope = {"_meta": {"ingested_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                                  "source_api": "credit-api", "api_version": body.get("api_version"),
                                  "request_cursor": cursor, "batch_run_id": run_id, "watermark_in": wm_in,
                                  "resource": resource},
                        "payload": body}
            # path keyed by (watermark, cursor): a retried page overwrites itself, never duplicates
            sink.write(f"{resource}/load_date={load_date}/wm={wm_slug}/page_{key}.json", json.dumps(envelope, separators=(",", ":")) + "\n")
            rows += len(body["data"])
            pages += 1
            if body["data"]:
                max_ts = max(max_ts, max(r["updated_at"] for r in body["data"] if r.get("updated_at")))
        retries = client.retries_used - retries_before
        control.finish(source, resource, "SUCCESS", max_ts, rows, pages, retries)
        print(f"[{resource}] {rows:,} rows in {pages} pages, watermark {wm_in} -> {max_ts}, retries {retries}")
        return {"resource": resource, "status": "SUCCESS", "rows": rows}
    except Exception as e:                      # watermark stays where it was; the next run repeats the work safely
        control.finish(source, resource, "FAILED", wm_in, rows, pages, client.retries_used - retries_before)
        print(f"[{resource}] FAILED: {e}")
        raise


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--api", default=os.getenv("API_URL", "http://credit-api:8000"))
    p.add_argument("--sink", default=os.getenv("BRONZE_ROOT", "/bronze"))
    p.add_argument("--control", default=os.getenv("CONTROL_DSN", "/tmp/control.db"))
    p.add_argument("--resources", default=",".join(RESOURCES))
    p.add_argument("--page-size", type=int, default=5000)
    a = p.parse_args()
    client = CreditApiClient(a.api, os.getenv("API_KEY", "dev-key-change-me"))
    sink, control = make_sink(a.sink), make_control(a.control)
    run_id = uuid.uuid4().hex[:12]
    for r in a.resources.split(","):
        extract_resource(client, sink, control, r, run_id, first=a.page_size)


if __name__ == "__main__":
    main()
