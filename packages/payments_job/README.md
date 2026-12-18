# payments-job

A small, tested, configurable Python package that a scheduler can run. It turns the Silver
payment rules of the Revolving Credit platform (`spark/silver/common.py`) into a job that:

1. reads payment events (JSON lines or Parquet),
2. rejects bad rows with a reason code (`missing_account_id`, `missing_or_invalid_amount`, ...),
3. fails closed when too many rows are rejected,
4. writes `valid/` (typed, newest version per event, signed amount, logical payment id) and `rejected/` as Parquet.

## Layout

```
packages/payments_job/
  pyproject.toml            package metadata, console script, pytest settings
  src/payments_job/
    config.py               settings from environment variables (no paths or secrets in code)
    errors.py               exit codes and the errors that map to them
    logging_setup.py        structured JSON logging
    rules.py                check_payments / shape_payments (pure PySpark functions)
    job.py                  read -> validate -> gate -> write
    cli.py, __main__.py     entry point (`payments-job` or `python -m payments_job`)
  tests/                    40 pytest tests, including PySpark on a local SparkSession
  sample_data/              a 12-row example input
```

## Configuration (environment variables, optionally overridden by flags)

| Variable | Default | Meaning |
|---|---|---|
| `PAYMENTS_JOB_INPUT` | required | input path (file or folder) |
| `PAYMENTS_JOB_OUTPUT` | required | output folder (`valid/` and `rejected/` are created inside) |
| `PAYMENTS_JOB_INPUT_FORMAT` | `json` | `json` or `parquet` |
| `PAYMENTS_JOB_MAX_REJECT_RATE` | `0.05` | above this share of rejected rows the job fails (exit 4) |
| `PAYMENTS_JOB_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `PAYMENTS_JOB_SPARK_MASTER` | `local[2]` | empty string = use the master given by `spark-submit` |
| `PAYMENTS_JOB_RUN_ID` | random | id written to the logs and to the lineage column |

Paths without a scheme use the default filesystem of the Spark installation. In the platform's
Docker cluster that is HDFS, so pass `file:///...` or `hdfs://...` explicitly when it matters.

This job needs no secrets. If one were needed (for example cloud credentials) it would come from the
environment or the platform's login, never from a file in the repository. See `.env.example`.

## Exit codes

| Code | Meaning | Should a scheduler retry? |
|---|---|---|
| 0 | success | - |
| 1 | unexpected error | maybe (infrastructure) |
| 2 | configuration error | no, fix the environment |
| 3 | input missing, unreadable, empty or without required columns | no, fix the input |
| 4 | quality gate: too many rejected rows | no, wrong data does not fix itself |

## Run

```bash
pip install -e ".[test]"                       # installs the `payments-job` command
# without installing: PYTHONPATH=src:$PYTHONPATH python3 -m payments_job   (keep any existing PYTHONPATH, as in the Spark container)
export PAYMENTS_JOB_INPUT=sample_data/payments_sample.json PAYMENTS_JOB_OUTPUT=/tmp/payments_out
PAYMENTS_JOB_MAX_REJECT_RATE=0.2 payments-job   # logs one JSON object per line on stdout
echo $?
```

With the default limit (5%) the sample file fails with exit code 4, because 1 of its 12 rows is rejected.

## Test

```bash
python -m pytest -v
```

The latest output is in `TEST_OUTPUT.txt`.
