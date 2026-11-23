"""Reconcile the ledger (API control totals) against gold.fact_ledger_daily.

Zero tolerance: any difference in event count or net amount fails the run.
Every comparison is written to gold.reconciliation_log (audit trail).
Exit code 0 = all days match, 1 = at least one mismatch.
"""
import argparse
import json
import os
import sys
import urllib.request
from datetime import datetime, timezone
from decimal import Decimal
import time
import urllib.request
from urllib.error import HTTPError, URLError

API_URL = os.environ.get("CREDIT_API_URL", "http://credit-api:8000")
API_KEY = os.environ.get("CREDIT_API_KEY", "dev-key-change-me")


def compare(api_rows, gold_rows):
    """Pure function. Each input: list of dicts with market, events, net_amount.
    Rows are summed per market (the ledger also splits by method).
    Returns a list of result dicts, one per market, with a status of MATCH or MISMATCH."""
    def totals(rows):
        out = {}
        for r in rows:
            ev, net = out.get(r["market"], (0, Decimal("0")))
            out[r["market"]] = (ev + int(r["events"]), net + Decimal(str(r["net_amount"])))
        return out

    a, g = totals(api_rows), totals(gold_rows)
    results = []
    for market in sorted(set(a) | set(g)):
        ae, an = a.get(market, (0, Decimal("0")))
        ge, gn = g.get(market, (0, Decimal("0")))
        ok = ae == ge and an == gn
        results.append({
            "market": market,
            "api_events": ae, "gold_events": ge,
            "api_net": an, "gold_net": gn,
            "status": "MATCH" if ok else "MISMATCH",
        })
    return results


RETRY_STATUS = {429, 500, 502, 503, 504}


def with_retries(fn, attempts=5, base=1.0, sleep=time.sleep):
    """Call fn(); retry transient network or server errors with a growing wait."""
    for i in range(attempts):
        try:
            return fn()
        except HTTPError as e: # HTTPError is a kind of URLError, so it goes first
            if e.code not in RETRY_STATUS or i == attempts - 1:
                raise
        except URLError:
            if i == attempts - 1:
                raise
        sleep(base * 2 ** i)


def _fetch_once(day):
    req = urllib.request.Request(
        f"{API_URL}/ledger/totals?business_date={day}",
        headers={"X-API-Key": API_KEY},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)["totals"]


def fetch_api(day):
    return with_retries(lambda: _fetch_once(day))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7,
                    help="how many of the most recent Gold business dates to check")
    args = ap.parse_args()

    from pyspark.sql import SparkSession  # imported here so unit tests need no Spark
    spark = SparkSession.builder.appName("reconcile").enableHiveSupport().getOrCreate()
    spark.sql("""
        CREATE TABLE IF NOT EXISTS gold.reconciliation_log (
            run_ts TIMESTAMP, business_date DATE, market STRING,
            api_events BIGINT, gold_events BIGINT,
            api_net DECIMAL(18,2), gold_net DECIMAL(18,2), status STRING
        ) USING iceberg
    """)

    days = [str(r[0]) for r in spark.sql(
        f"SELECT DISTINCT business_date FROM gold.fact_ledger_daily "
        f"ORDER BY business_date DESC LIMIT {args.days}").collect()]
    days.sort()

    run_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    log_rows, bad = [], 0
    for day in days:
        gold = [r.asDict() for r in spark.sql(
            f"SELECT market, SUM(events) AS events, SUM(net_amount) AS net_amount "
            f"FROM gold.fact_ledger_daily WHERE business_date = DATE'{day}' "
            f"GROUP BY market").collect()]
        for res in compare(fetch_api(day), gold):
            bad += res["status"] != "MATCH"
            print(f"[reconcile] {day} {res['market']:5} api={res['api_events']}/{res['api_net']} "
                  f"gold={res['gold_events']}/{res['gold_net']} {res['status']}")
            log_rows.append((run_ts, datetime.strptime(day, "%Y-%m-%d").date(), res["market"],
                             res["api_events"], res["gold_events"],
                             res["api_net"], res["gold_net"], res["status"]))

    if log_rows:
        spark.createDataFrame(
            log_rows,
            "run_ts timestamp, business_date date, market string, api_events long, "
            "gold_events long, api_net decimal(18,2), gold_net decimal(18,2), status string",
        ).writeTo("gold.reconciliation_log").append()

    print(f"[reconcile] checked {len(days)} days, mismatches: {bad}")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
