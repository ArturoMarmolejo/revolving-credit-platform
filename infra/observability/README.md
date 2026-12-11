# Observability (Prometheus + Grafana)

Basic version: three containers that watch the pipeline from Postgres only.

```
Postgres (control table + Airflow metadata)
   -> exporter (:9108)   reads Postgres on every scrape, publishes metrics
   -> Prometheus (:9090) scrapes the exporter every 30 s
   -> Grafana (:3000)    dashboard "Revolving Credit pipeline"
```

## Start / stop

The main stack (infra/hadoop) must be running at least for `postgres`:

    docker compose -p credit-hadoop -f infra/hadoop/docker-compose.yml up -d postgres
    docker compose -f infra/observability/docker-compose.yml up -d --build
    docker compose -f infra/observability/docker-compose.yml down

Grafana: http://localhost:3000 (user `admin`, dev-only password `localdevonly`,
override with `GRAFANA_PASSWORD`).

## Metrics

| Metric | Source | Meaning |
|---|---|---|
| `credit_exporter_up` | exporter | 1 if Postgres was readable |
| `credit_extract_rows/pages/retries` | `control.extract_control` | last extract per source/resource |
| `credit_extract_success`, `_quarantined` | same | status SUCCESS, quarantine flag |
| `credit_extract_finished_timestamp_seconds` | same | freshness (dashboard shows hours since) |
| `credit_dag_run_duration_seconds`, `credit_dag_run_success` | Airflow `dag_run` | last 14 runs |
| `credit_task_duration_seconds`, `credit_task_success` | Airflow `task_instance` | each task in the latest run; a failed gate = 0 |

## Limits of this basic version

- Gate details (reconciliation / expectation logs) live in Iceberg tables, so
  only the task pass/fail shows here, not the row-level findings.
- No alert rules yet; the dashboard has to be looked at.