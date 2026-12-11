"""Tiny Prometheus exporter: reads Postgres (control table + Airflow metadata)
and publishes pipeline health as metrics. No state: every scrape re-queries."""
import os
import time
from datetime import datetime, timezone

import psycopg2
from prometheus_client import start_http_server
from prometheus_client.core import REGISTRY, GaugeMetricFamily

PW = os.environ.get("HIVE_DB_PASSWORD", "localdevonly")
CONTROL_DSN = os.environ.get(
    "CONTROL_DSN", f"postgresql://hive:{PW}@postgres:5432/metastore_db")
AIRFLOW_DSN = os.environ.get(
    "AIRFLOW_DSN", f"postgresql://hive:{PW}@postgres:5432/airflow")
DAG_ID = os.environ.get("DAG_ID", "credit_daily")
RECENT_RUNS = int(os.environ.get("RECENT_RUNS", "14"))


def to_epoch(text):
    """control table stores ISO text like 2026-11-29T00:12:35Z -> epoch seconds."""
    if not text:
        return 0.0
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return 0.0


def query(dsn, sql):
    conn = psycopg2.connect(dsn, connect_timeout=5)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


class PipelineCollector:
    def collect(self):
        up = GaugeMetricFamily("credit_exporter_up",
                               "1 if Postgres was readable on this scrape")
        extract = {
            n: GaugeMetricFamily(f"credit_extract_{n}", h, labels=["source", "resource"])
            for n, h in [
                ("rows", "Rows pulled in the last extract"),
                ("pages", "Pages pulled in the last extract"),
                ("retries", "HTTP retries in the last extract"),
                ("quarantined", "1 if the resource is quarantined"),
                ("success", "1 if the last extract status is success"),
                ("watermark_timestamp_seconds", "Watermark as epoch seconds"),
                ("finished_timestamp_seconds", "When the last extract finished"),
            ]
        }
        run_dur = GaugeMetricFamily(
            "credit_dag_run_duration_seconds",
            "Duration of recent DAG runs", labels=["run_date"])
        run_ok = GaugeMetricFamily(
            "credit_dag_run_success", "1 if the DAG run succeeded",
            labels=["run_date"])
        task_dur = GaugeMetricFamily(
            "credit_task_duration_seconds",
            "Duration of each task in the latest DAG run", labels=["task_id"])
        task_ok = GaugeMetricFamily(
            "credit_task_success",
            "1 if the task succeeded in the latest DAG run (a failed gate = 0)",
            labels=["task_id"])
        try:
            rows = query(CONTROL_DSN,
                         "select source, resource, watermark, status, rows, pages, "
                         "retries, quarantine, finished_at from control.extract_control")
            for src, res, wm, st, n, p, r, q, fin in rows:
                lab = [src, res]
                extract["rows"].add_metric(lab, n or 0)
                extract["pages"].add_metric(lab, p or 0)
                extract["retries"].add_metric(lab, r or 0)
                extract["quarantined"].add_metric(lab, 1 if q else 0)
                extract["success"].add_metric(lab, 1 if (st or "").lower() == "success" else 0)
                extract["watermark_timestamp_seconds"].add_metric(lab, to_epoch(wm))
                extract["finished_timestamp_seconds"].add_metric(lab, to_epoch(fin))

            runs = query(AIRFLOW_DSN,
                         "select run_id, state, extract(epoch from (end_date - start_date)), "
                         "to_char(start_date, 'YYYY-MM-DD HH24:MI') "
                         f"from dag_run where dag_id = '{DAG_ID}' and end_date is not null "
                         f"order by start_date desc limit {RECENT_RUNS}")
            for _run_id, state, dur, day in runs:
                run_dur.add_metric([day], float(dur or 0))
                run_ok.add_metric([day], 1 if state == "success" else 0)

            tasks = query(AIRFLOW_DSN,
                          "select task_id, state, coalesce(duration, 0) from task_instance "
                          f"where dag_id = '{DAG_ID}' and run_id = (select run_id from dag_run "
                          f"where dag_id = '{DAG_ID}' order by start_date desc limit 1)")
            for tid, state, dur in tasks:
                task_dur.add_metric([tid], float(dur))
                task_ok.add_metric([tid], 1 if state == "success" else 0)
            up.add_metric([], 1)
        except Exception as exc:  # report, never crash the scrape
            print(f"scrape failed: {exc}", flush=True)
            up.add_metric([], 0)

        yield up
        yield from extract.values()
        for m in (run_dur, run_ok, task_dur, task_ok):
            yield m


if __name__ == "__main__":
    REGISTRY.register(PipelineCollector())
    start_http_server(9108)
    print("exporter listening on :9108", flush=True)
    while True:
        time.sleep(3600)