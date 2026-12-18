"""Structured logging: one JSON object per line on stdout, easy for a scheduler or a log tool to parse."""
from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone

LOGGER_NAME = "payments_job"


class StdoutHandler(logging.StreamHandler):
    """Always writes to the current sys.stdout (so tests and schedulers that swap it still work)."""

    def __init__(self):
        super().__init__(sys.stdout)

    @property
    def stream(self):
        return sys.stdout

    @stream.setter
    def stream(self, value):  # StreamHandler.__init__ assigns it; we ignore that
        pass


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        payload.update(getattr(record, "fields", {}))
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(level)
    logger.propagate = False
    if not any(getattr(h, "_payments_job", False) for h in logger.handlers):
        handler = StdoutHandler()
        handler.setFormatter(JsonFormatter())
        handler._payments_job = True
        logger.addHandler(handler)
    logging.getLogger("py4j").setLevel(logging.WARNING)   # Spark's Java bridge is very chatty
    return logger


def log_event(logger: logging.Logger, level: int, message: str, **fields) -> None:
    """Log a message with extra structured fields (counts, paths, run id)."""
    logger.log(level, message, extra={"fields": fields})
