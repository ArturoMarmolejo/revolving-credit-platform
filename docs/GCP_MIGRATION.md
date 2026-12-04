# GCP migration, stage A (free-tier proof)

Goal: show that the Silver and Gold logic runs on GCP services with no code rewrite, at about $0.

## Mapping

| On-prem (Docker) | GCP | Status |
|---|---|---|
| HDFS | Cloud Storage bucket `gs://revolving-credit-dev-lake` (us-central1) | Done: Silver Parquet exported and uploaded |
| Iceberg Silver tables | BigQuery dataset `credit_silver` (5 tables, 1,782,369 rows) | Done: loaded from Parquet |
| dbt on Spark SQL | dbt on BigQuery (`dbt-bigquery`, target `bq`) | Done: snapshot, 4 models, 15 tests pass |
| YARN + Spark | Dataproc Serverless | Not run (only paid step); design only |
| Airflow | Cloud Composer | Not used (cost); Airflow stays local |

## How the data moved

1. `spark/export/silver_to_parquet.py` writes the five Silver tables Gold needs as Parquet to HDFS `/export/silver/`.
2. Copy out of HDFS, then `gcloud storage rsync` to `gs://revolving-credit-dev-lake/silver/`.
3. `bq load --source_format=PARQUET` into `credit_silver.<table>`.
4. `dbt <snapshot|run|test> --target bq` builds `credit_gold` (dataset) from `credit_silver`.

## One code base, two engines

The Gold SQL runs on Spark and on BigQuery. The only differences are handled in the project:
- `sources.yml` picks the schema by `target.type` (`silver` or `credit_silver`).
- `fact_financing_plan` chooses date arithmetic by `target.type`.
- `concat_ws` was replaced by `concat`; `fact_ledger_daily` groups on plain columns (BigQuery rejects grouping an expression that is only part of a select expression).
- The snapshot uses `target_schema=target.schema`.

## Proof

BigQuery `credit_gold.fact_ledger_daily` equals the Spark Gold ledger that reconciles with the source API (checked for 2026-11-25 to 2026-11-27, events and net amount identical). Spark side after the edits: 15 dbt tests pass, reconcile 0 mismatches.

## Cost guardrails (personal, paid-plan account)

- Everything stays inside the Always Free limits (bucket 5 GB in us-central1; BigQuery 10 GiB storage, 1 TiB queries per month). Data used: about 52 MB Parquet, about 225 MB in BigQuery.
- BigQuery custom quota `Query usage per day` (project and per user) lowered to about 30 GiB.
- dbt target `bq` sets `maximum_bytes_billed: 2000000000` (2 GB per query).
- Budget alert of $1 (alerts only; budgets do not stop spending).
- Bucket soft-delete disabled; BigQuery tables expire after 7 days.
- No service-account keys: dbt and gcloud use user login (Application Default Credentials).

## Run it again

```bash
python3 -m venv ~/venvs/dbt-bq && ~/venvs/dbt-bq/bin/pip install dbt-bigquery
gcloud auth application-default login --no-launch-browser
cd dbt && export DBT_PROFILES_DIR=$PWD DBT_TARGET_PATH=/tmp/dbt_bq_target DBT_LOG_PATH=/tmp/dbt_bq_logs
~/venvs/dbt-bq/bin/dbt snapshot --target bq && ~/venvs/dbt-bq/bin/dbt run --target bq && ~/venvs/dbt-bq/bin/dbt test --target bq
```

## Clean up

```bash
bq rm -r -f -d revolving-credit-dev:credit_silver
bq rm -r -f -d revolving-credit-dev:credit_gold
gcloud storage rm -r gs://revolving-credit-dev-lake
```
