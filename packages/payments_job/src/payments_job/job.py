"""The job itself: read events, validate, write rejected rows, apply the quality gate, write valid rows."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Config
from .errors import InputDataError, QualityGateError
from .logging_setup import LOGGER_NAME, log_event
from .rules import REQUIRED_COLUMNS, check_payments, shape_payments

log = logging.getLogger(LOGGER_NAME)


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    input_rows: int
    rejected_rows: int
    valid_rows: int
    reject_rate: float
    reasons: Dict[str, int]


def build_spark(config: Config) -> SparkSession:
    builder = (SparkSession.builder.appName("payments-job")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false"))
    if config.spark_master:
        builder = builder.master(config.spark_master)
    return builder.getOrCreate()


def read_events(spark: SparkSession, config: Config) -> DataFrame:
    """Read the input and check it has the columns the rules need."""
    try:
        reader = spark.read.json if config.input_format == "json" else spark.read.parquet
        df = reader(config.input_path)
    except Exception as exc:  # unreadable or missing input: report it as an input problem
        raise InputDataError(f"cannot read {config.input_format} input at {config.input_path}: "
                             f"{type(exc).__name__}") from exc

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise InputDataError(f"input is missing required columns: {', '.join(missing)}")

    # Lineage columns are added when the input does not carry them.
    if "_ingested_at" not in df.columns:
        df = df.withColumn("_ingested_at", F.current_timestamp())
    if "_batch_run_id" not in df.columns:
        df = df.withColumn("_batch_run_id", F.lit(config.run_id))
    return df


def run(config: Config, spark: SparkSession) -> RunSummary:
    """Run the job. Raises InputDataError or QualityGateError for expected failures."""
    log_event(log, logging.INFO, "job started", run_id=config.run_id, input=config.input_path,
              output=config.output_path, input_format=config.input_format,
              max_reject_rate=config.max_reject_rate)

    events = read_events(spark, config)
    checked = check_payments(events).cache()
    try:
        total = checked.count()
        if total == 0:
            raise InputDataError("input has no rows")

        bad = checked.filter(F.col("_reason").isNotNull())
        good = checked.filter(F.col("_reason").isNull()).drop("_reason")
        rejected = bad.count()
        reasons = {r["_reason"]: r["count"] for r in bad.groupBy("_reason").count().collect()}
        rate = rejected / total

        # Rejected rows are always written, so people can see why the gate fired.
        bad.write.mode("overwrite").parquet(f"{config.output_path}/rejected")
        log_event(log, logging.INFO, "rejected rows written", run_id=config.run_id,
                  rejected_rows=rejected, reasons=reasons)

        if rate > config.max_reject_rate:
            log_event(log, logging.ERROR, "quality gate failed: valid output not written",
                      run_id=config.run_id, reject_rate=round(rate, 4), limit=config.max_reject_rate)
            raise QualityGateError(
                f"reject rate {rate:.2%} is above the limit {config.max_reject_rate:.2%} "
                f"({rejected} of {total} rows); reasons: {reasons}")

        shaped = shape_payments(good)
        shaped.write.mode("overwrite").parquet(f"{config.output_path}/valid")
        valid = shaped.count()
    finally:
        checked.unpersist()

    summary = RunSummary(config.run_id, total, rejected, valid, rate, reasons)
    log_event(log, logging.INFO, "job finished", run_id=config.run_id, input_rows=total,
              rejected_rows=rejected, valid_rows=valid, reject_rate=round(rate, 4))
    return summary
