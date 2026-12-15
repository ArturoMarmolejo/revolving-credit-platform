# Incremental load design note

**Goal:** load only changed rows from the credit API into Bronze, Silver and Gold, so that any run can be repeated or backfilled without duplicating or losing data.

## Design

| Step | What it does | Why it is safe |
|---|---|---|
| Extract (`extract/run_extract.py`) | Asks the API for rows with `updated_at` greater than the saved watermark, minus a lookback window (default 24 h) | The lookback re-reads a recent window, so late rows are not missed |
| Watermark (`extract/control.py`) | `start()` never changes the watermark; `finish(..., SUCCESS, max_ts)` advances it; a failure writes back the old value | The watermark is saved only after success and only moves forward (`max(old, newest seen)`) |
| Bronze | Raw pages, file path keyed by (watermark, page cursor) | A retried page overwrites its own file; Bronze is raw, so reads after the watermark moved can add files, and Silver removes the overlap |
| Silver (`spark/silver/common.py: upsert`) | `MERGE INTO ... ON business key WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE ... WHEN NOT MATCHED THEN INSERT` | A repeated row changes nothing, a newer version wins, an older version is ignored |
| Gate | `quality/reconcile.py` compares Gold with the source's own ledger, zero tolerance | An independent control total catches what tests on our own rows cannot |

## What was proven

| Guarantee | Evidence | Result |
|---|---|---|
| Watermark moves only after success; a failed run keeps it; the retry reuses the same files | `tests/test_incremental_idempotency.py` | 5 tests pass |
| Same watermark run twice gives the same files and content | same test file | pass |
| Late row missed without a lookback, caught with one; watermark never moves backward | same test file | pass |
| MERGE: rerun unchanged, newer version wins, stale late record ignored, new late record inserted, replay in any order gives the same table | `spark/silver/incremental_demo.py`, `docs/evidence/incremental_demo_output.txt` | 6 steps, all checks passed |
| Real Silver payments table is idempotent | `scripts/prove_silver_rerun.sh`, `docs/evidence/silver_rerun_proof.txt` | 574,316 rows, 574,316 keys, same checksum before and after two reruns |
| A late-arriving record is a real failure mode, not a theory | Study guide Part 12 | 20 events (2,275.00) were missing on 7 Nov until a control total found them; the lookback fixed it and 14 of 14 reconciliations matched |

## Limits (stated honestly)

- **Silent corrections:** the MERGE only updates when `updated_at` is newer. If the source corrects a value without changing `updated_at`, the fix is skipped; it needs a forced reload (see `docs/BACKFILL_AND_CDC.md`).
- **Hard deletes** are invisible to a watermark; the API has no delete marker.
- **The lookback is a guess:** 24 h must exceed the source's worst delay, which we only know by measuring it (the reconcile gate is the safety net).
- **Batch latency:** results are as fresh as the last run (daily). A streaming path exists for payments, but the daily DAG is the system of record.

Backfill plan and the comparison with CDC: `docs/BACKFILL_AND_CDC.md`.