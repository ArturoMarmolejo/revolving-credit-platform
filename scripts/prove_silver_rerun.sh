#!/usr/bin/env bash
# Proof that the Silver payments job is idempotent: run it twice on the same Bronze input
# and show that rows, distinct keys and a content checksum do not change.
# Run from the repo root with the data stack up:  bash scripts/prove_silver_rerun.sh
set -euo pipefail
CT=credit-hadoop-spark-client-1
Q="SELECT count(*) AS row_count, count(DISTINCT payment_id, event_type) AS distinct_keys, sum(xxhash64(payment_id, event_type, account_id, status, signed_amount, updated_at)) AS checksum FROM credit.silver.payments"

table() { docker exec -w /workspace "$CT" spark-submit spark/sql.py "$Q" 2>&1 | grep -E '^[+|]'; }
run_job() { docker exec -w /workspace "$CT" spark-submit spark/silver/payments.py >/dev/null 2>&1; }

echo "== A. before any rerun"
A=$(table); echo "$A"

echo "== running spark/silver/payments.py (run 1)"
run_job; echo "   finished OK"
echo "== B. after run 1"
B=$(table); echo "$B"

echo "== running spark/silver/payments.py (run 2, same Bronze input)"
run_job; echo "   finished OK"
echo "== C. after run 2 (must equal B)"
C=$(table); echo "$C"

if [ "$B" = "$C" ]; then
  echo "RESULT: run 2 is identical to run 1 (rows, keys and checksum): the job is idempotent"
else
  echo "RESULT: DIFFERENT, the rerun changed the table"; exit 1
fi