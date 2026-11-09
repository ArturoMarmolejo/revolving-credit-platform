"""Generate synthetic revolving-credit source data into SQLite (the 'source system').

Deterministic (seeded). Includes the edge cases from the PayPal story:
reversed payments, AutoPay failures and retries, financing plans that expire
mid-cycle, a few dirty rows (for the dead-letter path), and out-of-order updates.
"""
import os
import random
import sqlite3
from datetime import date, datetime, timedelta

DB = os.getenv("DB_PATH", "/data/credit.db")
N_ACCOUNTS = int(os.getenv("N_ACCOUNTS", "50000"))
MONTHS = 12
END = date(2026, 10, 31)          # last day of generated history
rnd = random.Random(42)

SCHEMA = """
CREATE TABLE accounts(account_id TEXT PRIMARY KEY, customer_token TEXT, market TEXT, status TEXT,
  credit_limit_cents INTEGER, apr_bps INTEGER, autopay_enabled INTEGER, opened_date TEXT, updated_at TEXT);
CREATE TABLE statements(statement_id TEXT PRIMARY KEY, account_id TEXT, period_start TEXT, period_end TEXT,
  closing_balance_cents INTEGER, minimum_due_cents INTEGER, due_date TEXT, updated_at TEXT);
CREATE TABLE payments(payment_id TEXT PRIMARY KEY, account_id TEXT, statement_id TEXT, event_type TEXT,
  amount_cents INTEGER, currency TEXT, method TEXT, status TEXT, reversal_of TEXT, attempt INTEGER,
  event_ts TEXT, updated_at TEXT, is_dirty INTEGER DEFAULT 0);
CREATE TABLE financing_plans(plan_id TEXT PRIMARY KEY, account_id TEXT, principal_cents INTEGER,
  promo_apr_bps INTEGER, start_date TEXT, end_date TEXT, status TEXT, updated_at TEXT);
CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT);
CREATE INDEX ix_acc ON accounts(updated_at, account_id);
CREATE INDEX ix_stm ON statements(updated_at, statement_id);
CREATE INDEX ix_pay ON payments(updated_at, payment_id);
CREATE INDEX ix_pln ON financing_plans(updated_at, plan_id);
"""


def ts(d: date, hour=None, minute=None) -> str:
    return datetime(d.year, d.month, d.day, hour if hour is not None else rnd.randint(0, 23),
                    minute if minute is not None else rnd.randint(0, 59), rnd.randint(0, 59)).strftime("%Y-%m-%dT%H:%M:%SZ")


def month_ends():
    out, y, m = [], END.year, END.month
    for _ in range(MONTHS):
        nxt = date(y + (m == 12), (m % 12) + 1, 1)
        out.append((date(y, m, 1), nxt - timedelta(days=1)))
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    return list(reversed(out))


def main():
    os.makedirs(os.path.dirname(DB), exist_ok=True)
    if os.path.exists(DB):
        os.remove(DB)
    con = sqlite3.connect(DB)
    con.executescript(SCHEMA)
    periods = month_ends()
    acc, stm, pay, pln = [], [], [], []
    pid = 0
    for i in range(1, N_ACCOUNTS + 1):
        aid = f"A{i:07d}"
        limit = rnd.choice([500, 1000, 1500, 2500, 5000, 7500, 10000]) * 100
        auto = 1 if rnd.random() < 0.45 else 0
        opened = END - timedelta(days=rnd.randint(200, 1500))
        acc.append((aid, f"tok_{rnd.getrandbits(48):012x}", "US" if rnd.random() < 0.8 else "INTL",
                    rnd.choices(["ACTIVE", "DELINQUENT", "CLOSED"], [0.9, 0.08, 0.02])[0],
                    limit, rnd.choice([1599, 1899, 2299, 2699, 2999]), auto, opened.isoformat(), ts(opened)))
        bal = 0
        for (ps, pe) in periods:
            spend = int(limit * rnd.uniform(0.02, 0.6))
            bal = max(0, bal + spend)
            minimum = max(2500, int(bal * 0.03))
            sid = f"S{i:07d}{pe.strftime('%y%m')}"
            due = pe + timedelta(days=25)
            stm.append((sid, aid, ps.isoformat(), pe.isoformat(), bal, minimum, due.isoformat(), ts(pe + timedelta(days=1), 2)))
            if rnd.random() < 0.93:                       # most statements get a payment
                amt = minimum if rnd.random() < 0.5 else int(bal * rnd.uniform(0.1, 1.0))
                amt = max(100, min(amt, bal))
                method = "AUTOPAY" if auto else "MANUAL"
                pdate = due - timedelta(days=rnd.randint(0, 20))
                if pdate > END:
                    continue
                if method == "AUTOPAY" and rnd.random() < 0.04:   # failed, then retried
                    pid += 1
                    pay.append((f"P{pid:09d}", aid, sid, "PAYMENT", amt, "USD", method, "FAILED", None, 1, ts(pdate), ts(pdate), 0))
                    pdate += timedelta(days=1)
                    attempt = 2
                else:
                    attempt = 1
                pid += 1
                orig = f"P{pid:09d}"
                pay.append((orig, aid, sid, "PAYMENT", amt, "USD", method, "POSTED", None, attempt, ts(pdate), ts(pdate), 0))
                bal = max(0, bal - amt)
                if rnd.random() < 0.012:                        # reversal / returned payment
                    pid += 1
                    rdate = min(pdate + timedelta(days=rnd.randint(1, 5)), END)
                    # 30% of reversals get an updated_at EARLIER than the original: out-of-order arrival
                    upd = ts(pdate - timedelta(hours=0), 0, 1) if rnd.random() < 0.3 else ts(rdate)
                    pay.append((f"P{pid:09d}", aid, sid, "REVERSAL", amt, "USD", method, "POSTED", orig, 1, ts(rdate), upd, 0))
                    bal += amt
        if rnd.random() < 0.15:                                  # special financing plan
            start = END - timedelta(days=rnd.randint(30, 300))
            end = start + timedelta(days=rnd.choice([180, 365]))
            end = end.replace(day=rnd.randint(5, 25)) if rnd.random() < 0.5 else end   # may expire mid-cycle
            pln.append((f"F{i:07d}", aid, rnd.randint(300, 3000) * 100, 0, start.isoformat(), end.isoformat(),
                        "EXPIRED" if end < END else "ACTIVE", ts(start)))
    # dirty rows for the dead-letter path (missing account / amount)
    for k in range(int(len(pay) * 0.003)):
        pid += 1
        d = END - timedelta(days=rnd.randint(0, 300))
        bad = rnd.choice(["no_account", "no_amount"])
        pay.append((f"P{pid:09d}", None if bad == "no_account" else f"A{rnd.randint(1, N_ACCOUNTS):07d}",
                    None, "PAYMENT", None if bad == "no_amount" else 1000, "USD", "MANUAL", "POSTED", None, 1, ts(d), ts(d), 1))
    con.executemany("INSERT INTO accounts VALUES (?,?,?,?,?,?,?,?,?)", acc)
    con.executemany("INSERT INTO statements VALUES (?,?,?,?,?,?,?,?)", stm)
    con.executemany("INSERT INTO payments VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", pay)
    con.executemany("INSERT INTO financing_plans VALUES (?,?,?,?,?,?,?,?)", pln)
    con.executemany("INSERT INTO meta VALUES (?,?)", [("drift", "none"), ("now", ts(END, 23, 59)), ("next_pid", str(pid + 1))])
    con.commit()
    print({"accounts": len(acc), "statements": len(stm), "payments": len(pay), "plans": len(pln)})
    con.close()


if __name__ == "__main__":
    main()
