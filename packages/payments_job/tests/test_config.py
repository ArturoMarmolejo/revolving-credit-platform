import pytest

from payments_job.config import Config
from payments_job.errors import ConfigError

GOOD = {"PAYMENTS_JOB_INPUT": "/data/in", "PAYMENTS_JOB_OUTPUT": "/data/out"}


def test_defaults_when_only_required_settings_are_given():
    cfg = Config.from_env(GOOD)
    assert (cfg.input_path, cfg.output_path) == ("/data/in", "/data/out")
    assert cfg.input_format == "json" and cfg.max_reject_rate == 0.05
    assert cfg.log_level == "INFO" and cfg.spark_master == "local[2]" and cfg.run_id


def test_all_settings_are_read_from_the_environment():
    cfg = Config.from_env({**GOOD, "PAYMENTS_JOB_INPUT_FORMAT": "Parquet", "PAYMENTS_JOB_MAX_REJECT_RATE": "0.2",
                           "PAYMENTS_JOB_LOG_LEVEL": "debug", "PAYMENTS_JOB_RUN_ID": "run-7"})
    assert cfg.input_format == "parquet" and cfg.max_reject_rate == 0.2
    assert cfg.log_level == "DEBUG" and cfg.run_id == "run-7"


def test_missing_required_settings_are_all_reported_together():
    with pytest.raises(ConfigError) as err:
        Config.from_env({})
    assert "PAYMENTS_JOB_INPUT" in str(err.value) and "PAYMENTS_JOB_OUTPUT" in str(err.value)


def test_blank_value_counts_as_missing():
    with pytest.raises(ConfigError):
        Config.from_env({**GOOD, "PAYMENTS_JOB_INPUT": "   "})


@pytest.mark.parametrize("name,value", [
    ("PAYMENTS_JOB_MAX_REJECT_RATE", "abc"),
    ("PAYMENTS_JOB_MAX_REJECT_RATE", "1.5"),
    ("PAYMENTS_JOB_MAX_REJECT_RATE", "-0.1"),
    ("PAYMENTS_JOB_INPUT_FORMAT", "csv"),
    ("PAYMENTS_JOB_LOG_LEVEL", "LOUD"),
])
def test_invalid_values_are_rejected(name, value):
    with pytest.raises(ConfigError) as err:
        Config.from_env({**GOOD, name: value})
    assert name in str(err.value)


def test_command_line_overrides_win_and_none_means_not_given():
    cfg = Config.from_env(GOOD).with_overrides(input_path="/other", max_reject_rate=None, input_format="parquet")
    assert cfg.input_path == "/other" and cfg.input_format == "parquet"
    assert cfg.max_reject_rate == 0.05
