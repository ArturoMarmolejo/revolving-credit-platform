"""Data-quality rules as plain data. One entry per table; each check has a severity.

kinds: unique | not_null | in_set | between | row_count
severity: critical (a failure stops the pipeline) | warning (only logged)
"""

def unique(col, sev="critical"):
    return {"kind": "unique", "column": col, "severity": sev}

def not_null(col, sev="critical"):
    return {"kind": "not_null", "column": col, "severity": sev}

def in_set(col, values, sev="critical"):
    return {"kind": "in_set", "column": col, "values": values, "severity": sev}

def between(col, lo, hi, sev="warning"):
    return {"kind": "between", "column": col, "min": lo, "max": hi, "severity": sev}

def row_count(lo, hi, sev="critical"):
    return {"kind": "row_count", "min": lo, "max": hi, "severity": sev}

MARKETS = ["US", "INTL"]
FINAL_STATUS = ["POSTED", "REVERSED", "FAILED"]

RULES = [
    {"layer": "silver", "table": "credit.silver.accounts", "checks": [
        unique("account_id"), not_null("account_id"),
        in_set("market", MARKETS),
        between("credit_limit", 0, 1000000),
        between("apr_pct", 0, 100),
        row_count(45000, 55000),
    ]},
    {"layer": "silver", "table": "credit.silver.payments", "checks": [
        unique("payment_id"), not_null("payment_id"), not_null("account_id"), not_null("event_ts"),
        between("amount", 0, 1000000),
        row_count(500000, 100000000),
    ]},
    {"layer": "silver", "table": "credit.silver.payments_logical", "checks": [
        not_null("account_id"), not_null("net_amount"),
        in_set("final_status", FINAL_STATUS),
        between("attempts", 1, 10),
        row_count(500000, 100000000),
    ]},
    {"layer": "gold", "table": "gold.fact_payment", "checks": [
        not_null("account_id"), not_null("net_amount"), not_null("payment_date"),
        in_set("final_status", FINAL_STATUS),
        row_count(500000, 100000000),
    ]},
    {"layer": "gold", "table": "gold.fact_credit_account_daily", "checks": [
        unique("account_day_key"), not_null("account_day_key"), not_null("account_id"),
        between("posted_payments", 0, 1000),
        between("reversed_payments", 0, 1000),
        row_count(1, 100000000),
    ]},
    {"layer": "gold", "table": "gold.fact_ledger_daily", "checks": [
        unique("ledger_key"), not_null("ledger_key"), not_null("business_date"),
        in_set("market", MARKETS),
        between("events", 1, 10000000, "critical"),
        row_count(1, 1000000),
    ]},
]
