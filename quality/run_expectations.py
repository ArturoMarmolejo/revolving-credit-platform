"""Run the data-quality rules with Great Expectations and gate the pipeline.

    spark-submit quality/run_expectations.py --layer silver     (or gold, or all)

Every check result is appended to gold.expectation_log. Exit code 1 if any CRITICAL
check failed; failed WARNING checks are only logged. GX and Spark are imported
lazily so the pure parts can be unit-tested without them.
"""
import argparse
import os
import sys
from datetime import datetime, timezone

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from quality.expectations.rules import RULES  # noqa: E402

KINDS = {"unique", "not_null", "in_set", "between", "row_count"}
SEVERITIES = {"critical", "warning"}


def validate_rules(rules):
    """Pure: return a list of problems in the rules definition (empty = fine)."""
    problems, seen = [], set()
    for entry in rules:
        t = entry["table"]
        if t in seen:
            problems.append(f"duplicate table {t}")
        seen.add(t)
        for c in entry["checks"]:
            if c["kind"] not in KINDS:
                problems.append(f"{t}: unknown kind {c['kind']}")
            if c["severity"] not in SEVERITIES:
                problems.append(f"{t}: unknown severity {c['severity']}")
            if c["kind"] != "row_count" and not c.get("column"):
                problems.append(f"{t}: {c['kind']} needs a column")
    return problems


def check_name(c):
    return c["kind"] if c["kind"] == "row_count" else f"{c['kind']}:{c['column']}"


def observed_text(result):
    """Pure: short description of what GX measured."""
    if "observed_value" in result:
        return str(result["observed_value"])
    if "unexpected_count" in result:
        return f"{result['unexpected_count']} of {result.get('element_count', '?')} rows failed"
    return ""


def summarize(rows):
    """Pure: rows are dicts with severity and success. Returns counts and the exit code."""
    crit = sum(1 for r in rows if r["severity"] == "critical" and not r["success"])
    warn = sum(1 for r in rows if r["severity"] == "warning" and not r["success"])
    ok = sum(1 for r in rows if r["success"])
    return {"passed": ok, "critical_failed": crit, "warning_failed": warn, "exit_code": 1 if crit else 0}


def build_expectation(c):
    import great_expectations.expectations as gxe
    k = c["kind"]
    if k == "unique":
        return gxe.ExpectColumnValuesToBeUnique(column=c["column"])
    if k == "not_null":
        return gxe.ExpectColumnValuesToNotBeNull(column=c["column"])
    if k == "in_set":
        return gxe.ExpectColumnValuesToBeInSet(column=c["column"], value_set=c["values"])
    if k == "between":
        return gxe.ExpectColumnValuesToBeBetween(column=c["column"], min_value=c["min"], max_value=c["max"])
    return gxe.ExpectTableRowCountToBeBetween(min_value=c["min"], max_value=c["max"])


def evaluate_table(source, table, df, checks, layer):
    """Run all checks for one DataFrame; returns result rows (dicts)."""
    asset = source.add_dataframe_asset(name=table.replace(".", "_"))
    batch = asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": df})
    rows = []
    for c in checks:
        r = batch.validate(build_expectation(c))
        rows.append({"layer": layer, "table": table, "check": check_name(c), "severity": c["severity"],
                     "success": bool(r.success), "observed": observed_text(r.result)})
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--layer", choices=["silver", "gold", "all"], default="all")
    args = ap.parse_args()
    problems = validate_rules(RULES)
    if problems:
        print("[expectations] bad rules:", problems)
        sys.exit(2)

    import great_expectations as gx
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("expectations").enableHiveSupport().getOrCreate()
    spark.sql("""CREATE TABLE IF NOT EXISTS gold.expectation_log (
        run_ts TIMESTAMP, layer STRING, table_name STRING, check_name STRING,
        severity STRING, success BOOLEAN, observed STRING) USING iceberg""")
    source = gx.get_context(mode="ephemeral").data_sources.add_spark(name="spark")

    run_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for entry in RULES:
        if args.layer in ("all", entry["layer"]):
            rows += evaluate_table(source, entry["table"], spark.table(entry["table"]), entry["checks"], entry["layer"])
    for r in rows:
        mark = "PASS" if r["success"] else ("FAIL" if r["severity"] == "critical" else "WARN")
        print(f"[expectations] {mark} {r['table']:34} {r['check']:28} {r['observed']}")
    if rows:
        spark.createDataFrame(
            [(run_ts, r["layer"], r["table"], r["check"], r["severity"], r["success"], r["observed"]) for r in rows],
            "run_ts timestamp, layer string, table_name string, check_name string, severity string, success boolean, observed string",
        ).writeTo("gold.expectation_log").append()
    s = summarize(rows)
    print(f"[expectations] layer={args.layer} passed={s['passed']} critical_failed={s['critical_failed']} warning_failed={s['warning_failed']}")
    sys.exit(s["exit_code"])


if __name__ == "__main__":
    main()
