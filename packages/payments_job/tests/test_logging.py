import json
import logging

from payments_job.logging_setup import JsonFormatter, log_event, setup_logging


def test_json_formatter_includes_message_and_structured_fields():
    record = logging.LogRecord("payments_job", logging.INFO, __file__, 1, "job finished", None, None)
    record.fields = {"valid_rows": 3, "run_id": "r1"}
    out = json.loads(JsonFormatter().format(record))
    assert out["message"] == "job finished" and out["level"] == "INFO"
    assert out["valid_rows"] == 3 and out["run_id"] == "r1" and "ts" in out


def test_log_event_writes_one_json_line_to_stdout(capsys):
    logger = setup_logging("INFO")
    log_event(logger, logging.INFO, "hello", rows=5)
    line = capsys.readouterr().out.strip().splitlines()[-1]
    assert json.loads(line)["rows"] == 5
    