"""Configuration from environment variables (optionally overridden by command-line flags).

No paths and no secrets live in the code. Every setting has the prefix PAYMENTS_JOB_.
If a secret were ever needed (for example cloud credentials) it would also come from the
environment or from the platform's own login, never from a file in the repository.
"""
from __future__ import annotations

import os
import uuid
from dataclasses import dataclass, replace
from typing import Mapping, Optional

from .errors import ConfigError

PREFIX = "PAYMENTS_JOB_"
INPUT_FORMATS = ("json", "parquet")
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")


@dataclass(frozen=True)
class Config:
    input_path: str
    output_path: str
    input_format: str = "json"
    max_reject_rate: float = 0.05
    log_level: str = "INFO"
    spark_master: str = "local[2]"
    run_id: str = ""

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "Config":
        """Read and validate the environment. All problems are reported together."""
        env = os.environ if env is None else env

        def get(name: str, default: Optional[str] = None) -> Optional[str]:
            value = env.get(PREFIX + name)
            return default if value is None or value.strip() == "" else value.strip()

        problems = []
        input_path = get("INPUT")
        output_path = get("OUTPUT")
        if not input_path:
            problems.append(f"{PREFIX}INPUT is required (path of the payment events)")
        if not output_path:
            problems.append(f"{PREFIX}OUTPUT is required (folder for the results)")

        input_format = (get("INPUT_FORMAT", "json") or "json").lower()
        if input_format not in INPUT_FORMATS:
            problems.append(f"{PREFIX}INPUT_FORMAT must be one of {INPUT_FORMATS}, got {input_format!r}")

        raw_rate = get("MAX_REJECT_RATE", "0.05")
        rate = 0.05
        try:
            rate = float(raw_rate)
            if not 0.0 <= rate <= 1.0:
                raise ValueError
        except (TypeError, ValueError):
            problems.append(f"{PREFIX}MAX_REJECT_RATE must be a number between 0 and 1, got {raw_rate!r}")

        log_level = (get("LOG_LEVEL", "INFO") or "INFO").upper()
        if log_level not in LOG_LEVELS:
            problems.append(f"{PREFIX}LOG_LEVEL must be one of {LOG_LEVELS}, got {log_level!r}")

        if problems:
            raise ConfigError("; ".join(problems))

        return cls(
            input_path=input_path,
            output_path=output_path,
            input_format=input_format,
            max_reject_rate=rate,
            log_level=log_level,
            spark_master=get("SPARK_MASTER", "local[2]"),
            run_id=get("RUN_ID", uuid.uuid4().hex[:12]),
        )

    def with_overrides(self, **changes) -> "Config":
        """Command-line flags win over the environment; None means 'not given'."""
        return replace(self, **{k: v for k, v in changes.items() if v is not None})
