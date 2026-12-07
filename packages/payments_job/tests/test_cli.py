"""Exit codes and log output of the command-line entry point."""
import json

from payments_job import cli
from helpers import row, write_json


def env_for(tmp_path, **extra):
    return {"PAYMENTS_JOB_INPUT": str(tmp_path / "in.json"), "PAYMENTS_JOB_OUTPUT": str(tmp_path / "out"), **extra}


def test_missing_configuration_exits_2_without_starting_spark(capsys):
    assert cli.main([], env={}) == 2
    assert "PAYMENTS_JOB_INPUT" in capsys.readouterr().out


def test_missing_input_exits_3(spark, tmp_path):
    assert cli.main([], spark=spark, env=env_for(tmp_path)) == 3


def test_too_many_rejected_rows_exits_4(spark, tmp_path):
    write_json(tmp_path / "in.json", [row(payment_id="A"), row(payment_id="B", account_id=None)])
    assert cli.main([], spark=spark, env=env_for(tmp_path, PAYMENTS_JOB_MAX_REJECT_RATE="0.1")) == 4


def test_unexpected_error_exits_1(spark, tmp_path, monkeypatch):
    def boom(config, spark):
        raise RuntimeError("disk on fire")
    monkeypatch.setattr(cli, "run", boom)
    assert cli.main([], spark=spark, env=env_for(tmp_path)) == 1


def test_success_exits_0_and_logs_json_lines(spark, tmp_path, capsys):
    write_json(tmp_path / "in.json", [row(payment_id=f"P{i}") for i in range(4)])
    code = cli.main(["--max-reject-rate", "0.5"], spark=spark, env=env_for(tmp_path))
    assert code == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    finished = [entry for entry in lines if entry["message"] == "job finished"]
    assert finished and finished[0]["valid_rows"] == 4
