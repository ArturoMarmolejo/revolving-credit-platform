import json

from streaming.producer import to_message

REC = {"payment_id": "P000324188", "account_id": "A0030771", "event_type": "PAYMENT",
       "amount": "72.60", "status": "POSTED", "reversal_of": None,
       "event_ts": "2025-12-05T04:58:50Z", "updated_at": "2025-12-05T00:00:29Z"}


def test_key_is_payment_id():
    key, _ = to_message(REC, produced_at="2026-11-26T00:00:00Z")
    assert key == b"P000324188"


def test_value_keeps_every_field_and_adds_produced_at():
    _, value = to_message(REC, produced_at="2026-11-26T00:00:00Z")
    body = json.loads(value)
    assert body["amount"] == "72.60" and body["reversal_of"] is None
    assert body["produced_at"] == "2026-11-26T00:00:00Z"
    assert {k: body[k] for k in REC} == REC


def test_input_record_is_not_modified():
    to_message(REC)
    assert "produced_at" not in REC
