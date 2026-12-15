# Backfill plan and CDC comparison

## 1. Backfill plan: three bad days

**Scenario:** the source (or our pipeline) was wrong for 3 days, for example 10, 11 and 12 November, and it is now 15 November. Every step below is idempotent, so if anything is interrupted, repeat from step 2.

| # | Step | Command or action | Why |
|---|---|---|---|
| 0 | Pause the schedule | Pause `credit_daily` in Airflow | A scheduled run must not overlap the backfill |
| 1 | Scope it | Affected resources (for example `payments`) and the start of the first bad day. Lookback hours = hours from that start back to the current watermark's time: from 10 Nov 00:00 to 15 Nov is 5 days, plus a margin, so 144 h | The lookback is measured back from the watermark, not from today |
| 2 | Re-extract the window | `python -m extract.run_extract --resources payments --lookback-hours 144` (in the spark-client container, workdir `/workspace`) | Non-destructive: the watermark never moves backward, so it cannot be left rolled back by mistake. The exact alternative is `control.quarantine(source, resource, <watermark at start of window>)` then `control.release(...)` |
| 3 | Bronze | Nothing to delete | Pages for the same (watermark, cursor) overwrite themselves; the raw files from the bad runs stay as an audit trail |
| 4 | Silver | `spark-submit spark/silver/payments.py` (and the other affected Silver jobs) | The MERGE replaces a row only when the source version has a newer `updated_at`; unchanged rows are untouched |
| 4b | If the source fixed values without changing `updated_at` | Exceptional path: delete only the affected keys or days from the Silver table, then rerun the job so they are inserted fresh. Record it in the run notes | The MERGE condition would otherwise skip the correction |
| 5 | Gold | `dbt run`, then `dbt test`; the account snapshot uses the `check` strategy, so only real changes create versions | Rebuild from corrected Silver |
| 6 | Verify | `spark-submit quality/reconcile.py --days 7` must report all days MATCH (zero tolerance); expectations gates pass; compare row counts per day before and after | An independent control total proves the backfill, and every comparison is stored in `gold.reconciliation_log` |
| 7 | Resume | Unpause `credit_daily` | Normal runs continue from the saved watermark |

**Precedent:** on 7 Nov a one-off recovery with a 96-hour window added 2,043 payment events to Silver and the missing 20 events (2,275.00) were recovered; the gap closed to zero.

## 2. Watermark extraction versus change data capture (CDC)

| | Watermark (this project) | Log-based CDC (for example Debezium) |
|---|---|---|
| How it works | Query rows with `updated_at` greater than the saved watermark | Read the source database's transaction log and emit every committed change |
| Source requirements | A reliable, indexed `updated_at` column and any query or API access | Log access and database configuration, plus a connector and usually Kafka |
| Hard deletes | Invisible (needs a soft-delete flag or a full comparison) | Captured as delete events |
| Late or out-of-order rows | Missed unless a lookback window re-reads them | Captured in commit order, with a log position as the cursor |
| Intermediate states | Only the latest state between two runs | Every change, so full history |
| Silent corrections (no `updated_at` bump) | Missed | Captured |
| Latency | Batch: as fresh as the last run | Seconds |
| Effort and risk | Low; easy to run and to debug | Higher: connector operations, schema changes, log retention |
| Idempotency needs | Sink must absorb re-reads (MERGE on key plus newer-wins) | Sink must absorb at-least-once delivery (the same MERGE) |

**Choice for this project:** the source is an API with `updated_at`, so a watermark with a lookback is the simplest correct tool, and the independent reconciliation covers what a watermark cannot see. If the source were a database where deletes, history or sub-minute freshness mattered, CDC would be the better fit. Even then the sink would stay the same MERGE, which is why that design carries over.