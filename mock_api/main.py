"""Mock revolving-credit source API (REST).

Mimics the service APIs in the PayPal story: cursor pagination, updated_since
watermarks, API-key auth, occasional 429/503, and a switchable schema drift.
"""
import base64
import json
import os
import random
import sqlite3
import time
from datetime import datetime, timedelta

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response

DB = os.getenv("DB_PATH", "/data/credit.db")
API_KEY = os.getenv("API_KEY", "dev-key-change-me")
FLAKY = float(os.getenv("FLAKY_RATE", "0.02"))        # share of calls that return 503
THROTTLE = float(os.getenv("THROTTLE_RATE", "0.02"))  # share of calls that return 429
app = FastAPI(title="Mock Credit API")

RES = {  # resource -> (table, primary key)
    "accounts": ("accounts", "account_id"),
    "statements": ("statements", "statement_id"),
    "payments": ("payments", "payment_id"),
    "financing-plans": ("financing_plans", "plan_id"),
}
MONEY = {"credit_limit_cents": "credit_limit", "closing_balance_cents": "closing_balance",
         "minimum_due_cents": "minimum_due", "amount_cents": "amount", "principal_cents": "principal"}


def db():
    con = sqlite3.connect(DB)
    con.row_factory = sqlite3.Row
    return con


def meta(con, k):
    return con.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()[0]


def guard(x_api_key: str = Header(default="")):
    if x_api_key != API_KEY:
        raise HTTPException(401, "bad api key")
    r = random.random()
    if r < THROTTLE:
        raise HTTPException(429, "slow down", headers={"Retry-After": "1"})
    if r < THROTTLE + FLAKY:
        raise HTTPException(503, "temporarily unavailable")


def shape(row: dict, drift: str, resource: str) -> dict:
    """Convert cents to the API's normal money format; apply schema drift."""
    out = {}
    for k, v in row.items():
        if k == "is_dirty":
            continue
        if k in MONEY:
            name = MONEY[k]
            if v is None:
                out[name] = None
            elif drift == "breaking":
                out[name] = int(v)                      # breaking: decimal string -> integer cents
            else:
                out[name] = f"{v / 100:.2f}"            # normal: decimal string in dollars
        else:
            out[k] = v
    if drift == "additive" and resource == "accounts":
        out["risk_band"] = random.choice(["A", "B", "C"])  # new optional field
    return out


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/v1/{resource}", dependencies=[Depends(guard)])
def list_resource(resource: str, updated_since: str | None = None,
                  first: int = Query(1000, ge=1, le=5000), after: str | None = None):
    if resource not in RES:
        raise HTTPException(404, "unknown resource")
    table, pk = RES[resource]
    con = db()
    where, args = [], []
    if after:
        last_ts, last_id = json.loads(base64.urlsafe_b64decode(after.encode()))
        where.append(f"(updated_at, {pk}) > (?, ?)")
        args += [last_ts, last_id]
    elif updated_since:
        where.append("updated_at > ?")
        args.append(updated_since)
    sql = f"SELECT * FROM {table}" + (" WHERE " + " AND ".join(where) if where else "")
    sql += f" ORDER BY updated_at, {pk} LIMIT ?"
    rows = con.execute(sql, args + [first + 1]).fetchall()
    has_next = len(rows) > first
    rows = rows[:first]
    drift = meta(con, "drift")
    data = [shape(dict(r), drift, resource) for r in rows]
    cursor = None
    if rows:
        cursor = base64.urlsafe_b64encode(json.dumps([rows[-1]["updated_at"], rows[-1][pk]]).encode()).decode()
    con.close()
    return {"data": data, "page_info": {"has_next": has_next, "end_cursor": cursor},
            "api_version": "2026-10" if drift != "breaking" else "2026-11"}


@app.get("/ledger/totals", dependencies=[Depends(guard)])
def ledger_totals(business_date: str):
    """Authoritative control totals: net posted payments by market and method, clean rows only."""
    con = db()
    rows = con.execute("""
      SELECT a.market, p.method,
             SUM(CASE WHEN p.event_type='PAYMENT' THEN p.amount_cents ELSE -p.amount_cents END) AS net_cents,
             COUNT(*) AS events
      FROM payments p JOIN accounts a ON a.account_id = p.account_id
      WHERE p.is_dirty=0 AND p.status='POSTED' AND substr(p.event_ts,1,10)=?
      GROUP BY a.market, p.method ORDER BY 1,2""", (business_date,)).fetchall()
    con.close()
    return {"business_date": business_date,
            "totals": [{"market": r["market"], "method": r["method"], "net_amount": f"{r['net_cents'] / 100:.2f}",
                        "events": r["events"]} for r in rows]}


@app.post("/admin/drift", dependencies=[Depends(guard)])
def set_drift(mode: str = Query(pattern="^(none|additive|breaking)$")):
    con = db()
    con.execute("UPDATE meta SET v=? WHERE k='drift'", (mode,))
    con.commit()
    con.close()
    return {"drift": mode}


@app.post("/admin/tick", dependencies=[Depends(guard)])
def tick(payments: int = 2000, updates: int = 500):
    """Advance the source by one day: new payments, a few reversals, and some account changes."""
    con = db()
    now = datetime.strptime(meta(con, "now"), "%Y-%m-%dT%H:%M:%SZ") + timedelta(days=1)
    nxt = int(meta(con, "next_pid"))
    accts = [r[0] for r in con.execute("SELECT account_id FROM accounts ORDER BY RANDOM() LIMIT ?", (payments,))]
    stamp = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")
    new, rev = [], 0
    for a in accts:
        pid = f"P{nxt:09d}"
        nxt += 1
        t = now + timedelta(seconds=random.randint(0, 80000))
        amt = random.choice([2500, 5000, 10000, 25000, 40000])
        new.append((pid, a, None, "PAYMENT", amt, "USD", "MANUAL", "POSTED", None, 1, stamp(t), stamp(t), 0))
        if random.random() < 0.01:
            rid = f"P{nxt:09d}"
            nxt += 1
            t2 = t + timedelta(hours=2)
            new.append((rid, a, None, "REVERSAL", amt, "USD", "MANUAL", "POSTED", pid, 1, stamp(t2), stamp(t2), 0))
            rev += 1
    con.executemany("INSERT INTO payments VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", new)
    ids = [r[0] for r in con.execute("SELECT account_id FROM accounts ORDER BY RANDOM() LIMIT ?", (updates,))]
    for a in ids:  # credit-limit change or autopay toggle (SCD2 material)
        t = stamp(now + timedelta(seconds=random.randint(0, 80000)))
        if random.random() < 0.5:
            con.execute("UPDATE accounts SET credit_limit_cents=credit_limit_cents+50000, updated_at=? WHERE account_id=?", (t, a))
        else:
            con.execute("UPDATE accounts SET autopay_enabled=1-autopay_enabled, updated_at=? WHERE account_id=?", (t, a))
    con.execute("UPDATE meta SET v=? WHERE k='now'", (stamp(now.replace(hour=23, minute=59, second=59)),))
    con.execute("UPDATE meta SET v=? WHERE k='next_pid'", (str(nxt),))
    con.commit()
    con.close()
    return {"day": now.date().isoformat(), "new_payment_events": len(new), "reversals": rev, "accounts_changed": len(ids)}

# ---------------------------------------------------------------------------
# GraphQL endpoint (payments only). Same data and same paging as the REST route.
# ---------------------------------------------------------------------------
from typing import List, Optional  # noqa: E402

import strawberry  # noqa: E402
from strawberry.fastapi import GraphQLRouter  # noqa: E402


@strawberry.type
class Payment:
    # Every field is optional on purpose: the source data includes dirty rows
    # (null ids, bad amounts) and the extractor must receive them like the REST route does.
    payment_id: Optional[str]
    account_id: Optional[str]
    statement_id: Optional[str]
    event_type: Optional[str]
    amount: Optional[str]
    currency: Optional[str]
    method: Optional[str]
    status: Optional[str]
    reversal_of: Optional[str]
    attempt: Optional[int]
    event_ts: Optional[str]
    updated_at: Optional[str]


@strawberry.type
class PageInfo:
    has_next: bool
    end_cursor: Optional[str]


@strawberry.type
class PaymentPage:
    data: List[Payment]
    page_info: PageInfo
    api_version: str


@strawberry.type
class Query:
    @strawberry.field
    def payments(self, updated_since: Optional[str] = None, first: int = 1000,
                 after: Optional[str] = None) -> PaymentPage:
        if not 1 <= first <= 5000:
            raise ValueError("first must be between 1 and 5000")
        body = list_resource("payments", updated_since, first, after)   # reuse the REST logic
        rows = []
        for r in body["data"]:
            if isinstance(r.get("amount"), int):    # breaking drift sends integer cents
                raise ValueError("schema contract violated: amount must be a decimal string")
            rows.append(Payment(**{f: r.get(f) for f in Payment.__annotations__}))
        info = body["page_info"]
        return PaymentPage(data=rows, page_info=PageInfo(has_next=info["has_next"], end_cursor=info["end_cursor"]),
                           api_version=body["api_version"])


app.include_router(GraphQLRouter(strawberry.Schema(query=Query)), prefix="/graphql",
                   dependencies=[Depends(guard)])
