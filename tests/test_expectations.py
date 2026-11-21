from quality.expectations.rules import RULES
from quality.run_expectations import check_name, observed_text, summarize, validate_rules


def test_rules_are_valid():
    assert validate_rules(RULES) == []


def test_bad_rules_are_reported():
    bad = [{"layer": "silver", "table": "t", "checks": [{"kind": "nope", "column": "a", "severity": "critical"},
                                                        {"kind": "unique", "severity": "wrong"}]}]
    problems = validate_rules(bad)
    assert any("unknown kind" in p for p in problems)
    assert any("unknown severity" in p for p in problems)
    assert any("needs a column" in p for p in problems)


def test_check_names():
    assert check_name({"kind": "row_count"}) == "row_count"
    assert check_name({"kind": "unique", "column": "id"}) == "unique:id"


def test_observed_text():
    assert observed_text({"observed_value": 5}) == "5"
    assert observed_text({"unexpected_count": 2, "element_count": 10}) == "2 of 10 rows failed"


def test_critical_failure_sets_exit_code():
    rows = [{"severity": "critical", "success": True}, {"severity": "warning", "success": False}]
    assert summarize(rows)["exit_code"] == 0 and summarize(rows)["warning_failed"] == 1
    rows.append({"severity": "critical", "success": False})
    assert summarize(rows)["exit_code"] == 1
