"""Command-line entry point: `payments-job` or `python -m payments_job`.

Exit codes: 0 ok, 1 unexpected error, 2 configuration, 3 input, 4 quality gate (see errors.py).
"""
from __future__ import annotations

import argparse
import logging
import sys
from typing import Optional, Sequence

from pyspark.sql import SparkSession

from . import __version__
from .config import Config
from .errors import EXIT_OK, EXIT_UNEXPECTED, PaymentsJobError
from .job import build_spark, run
from .logging_setup import log_event, setup_logging


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="payments-job", description=__doc__.split("\n")[0])
    p.add_argument("--input", dest="input_path", help="override PAYMENTS_JOB_INPUT")
    p.add_argument("--output", dest="output_path", help="override PAYMENTS_JOB_OUTPUT")
    p.add_argument("--input-format", choices=["json", "parquet"], help="override PAYMENTS_JOB_INPUT_FORMAT")
    p.add_argument("--max-reject-rate", type=float, help="override PAYMENTS_JOB_MAX_REJECT_RATE (0 to 1)")
    p.add_argument("--log-level", help="override PAYMENTS_JOB_LOG_LEVEL")
    p.add_argument("--version", action="version", version=f"payments-job {__version__}")
    return p


def main(argv: Optional[Sequence[str]] = None, spark: Optional[SparkSession] = None,
         env=None) -> int:
    """Run the job and return the exit code (the caller decides whether to exit)."""
    log = setup_logging("INFO")
    args = build_parser().parse_args(argv)
    created_spark = False
    try:
        config = Config.from_env(env).with_overrides(
            input_path=args.input_path, output_path=args.output_path, input_format=args.input_format,
            max_reject_rate=args.max_reject_rate,
            log_level=args.log_level.upper() if args.log_level else None)
        log = setup_logging(config.log_level)
        if spark is None:
            spark = build_spark(config)
            created_spark = True
        run(config, spark)
        return EXIT_OK
    except PaymentsJobError as exc:
        log_event(log, logging.ERROR, str(exc), error_type=type(exc).__name__, exit_code=exc.exit_code)
        return exc.exit_code
    except Exception:
        log.exception("unexpected error")
        return EXIT_UNEXPECTED
    finally:
        if created_spark and spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
