from quality.schema_drift import compare, infer_schema

REF = {"id": "string", "amount": "string", "limit": "integer"}


def test_no_change():
    obs = infer_schema([{"id": "a", "amount": "1.00", "limit": 5}])
    assert compare(REF, obs) == ([], [], [])


def test_additive_field():
    obs = infer_schema([{"id": "a", "amount": "1.00", "limit": 5, "risk_band": "A"}])
    assert compare(REF, obs) == (["risk_band"], [], [])


def test_removed_field_is_breaking():
    obs = infer_schema([{"id": "a", "amount": "1.00"}])
    assert compare(REF, obs) == ([], ["limit"], [])


def test_retyped_field_is_breaking():
    obs = infer_schema([{"id": "a", "amount": 100, "limit": 5}])
    assert compare(REF, obs) == ([], [], ["amount"])


def test_nulls_are_ignored():
    obs = infer_schema([{"id": "a", "amount": None, "limit": 5}, {"id": "b", "amount": "2.00", "limit": None}])
    assert compare(REF, obs) == ([], [], [])


def test_mixed_types_are_breaking():
    obs = infer_schema([{"id": "a", "amount": "1.00", "limit": 5}, {"id": "b", "amount": 100, "limit": 5}])
    assert compare(REF, obs) == ([], [], ["amount"])
