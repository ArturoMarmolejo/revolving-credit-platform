"""Exit codes and the errors that map to them, so a scheduler can tell failures apart."""

EXIT_OK = 0
EXIT_UNEXPECTED = 1   # a bug or an infrastructure problem: retrying may help
EXIT_CONFIG = 2       # wrong or missing configuration: fix the environment, do not retry
EXIT_INPUT = 3        # input missing, unreadable or without the required columns
EXIT_QUALITY = 4      # too many rejected rows: bad data, fail closed (a retry will not fix it)


class PaymentsJobError(Exception):
    """Base class: every expected failure carries the exit code it should produce."""

    exit_code = EXIT_UNEXPECTED


class ConfigError(PaymentsJobError):
    exit_code = EXIT_CONFIG


class InputDataError(PaymentsJobError):
    exit_code = EXIT_INPUT


class QualityGateError(PaymentsJobError):
    exit_code = EXIT_QUALITY
