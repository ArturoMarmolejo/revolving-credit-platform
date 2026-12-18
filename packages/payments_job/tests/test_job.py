"""The whole job against files in a temporary folder (local Spark)."""
import os

import pytest

from payments_job.config import Config
from payments_job.errors import InputDataError, QualityGateError
from payments_job.job import run
from helpers import SCHEMA, row, write_json


def make_config(tmp_path, **kw):
    return Config(input_path=str(tmp_path / "in.json"), output_path=str(tmp_path / "out"),
                  run_id="test-run", **kw)


def good_rows(n=9):
    return [row(payment_id=f"P{i}", updated_at=f"2026-11-20 10:0{i % 10}:00") for i in range(n)]


def test_happy_path_writes_valid_and_rejected_parquet(spark, tmp_path):
    rows = good_rows(9) + [row(payment_id="BAD", account_id=None)]
    write_json(tmp_path / "in.json", rows)
    summary = run(make_config(tmp_path, max_reject_rate=0.2), spark)
    assert (summary.input_rows, summary.rejected_rows, summary.valid_rows) == (10, 1, 9)
    assert summary.reasons == {"missing_account_id": 1}
    assert spark.read.parquet(str(tmp_path / "out" / "valid")).count() == 9
    assert spark.read.parquet(str(tmp_path / "out" / "rejected")).count() == 1


def test_running_twice_gives_the_same_result(spark, tmp_path):
    write_json(tmp_path / "in.json", good_rows(5))
    cfg = make_config(tmp_path)
    first, second = run(cfg, spark), run(cfg, spark)
    assert first.valid_rows == second.valid_rows == 5
    assert spark.read.parquet(str(tmp_path / "out" / "valid")).count() == 5


def test_quality_gate_fails_closed_and_keeps_rejected_rows(spark, tmp_path):
    rows = good_rows(2) + [row(payment_id=f"B{i}", amount=None) for i in range(3)]
    write_json(tmp_path / "in.json", rows)
    with pytest.raises(QualityGateError) as err:
        run(make_config(tmp_path, max_reject_rate=0.10), spark)
    assert "missing_or_invalid_amount" in str(err.value)
    assert os.path.exists(tmp_path / "out" / "rejected")
    assert not os.path.exists(tmp_path / "out" / "valid")      # nothing trusted was published


def test_input_without_required_columns_is_rejected(spark, tmp_path):
    write_json(tmp_path / "in.json", good_rows(3), drop=("amount", "updated_at"))
    with pytest.raises(InputDataError) as err:
        run(make_config(tmp_path), spark)
    assert "amount" in str(err.value) and "updated_at" in str(err.value)


def test_missing_input_path_is_an_input_error(spark, tmp_path):
    with pytest.raises(InputDataError):
        run(make_config(tmp_path), spark)


def test_input_with_no_rows_is_an_input_error(spark, tmp_path):
    spark.createDataFrame([], SCHEMA).write.parquet(str(tmp_path / "empty"))
    cfg = Config(input_path=str(tmp_path / "empty"), output_path=str(tmp_path / "out"), input_format="parquet")
    with pytest.raises(InputDataError) as err:
        run(cfg, spark)
    assert "no rows" in str(err.value)


def test_lineage_columns_are_added_when_the_input_has_none(spark, tmp_path):
    write_json(tmp_path / "in.json", good_rows(3), drop=("_ingested_at", "_batch_run_id"))
    run(make_config(tmp_path), spark)
    out = spark.read.parquet(str(tmp_path / "out" / "valid")).collect()
    assert {r["_batch_run_id"] for r in out} == {"test-run"}
