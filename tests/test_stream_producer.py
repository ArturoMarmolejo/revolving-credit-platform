import json

import pytest

from streaming.producer import forward, next_position, normalize, resolve_since, to_message, with_lookback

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


def test_explicit_since_is_used_as_given():
    assert resolve_since("2026-11-10T00:00:00Z", None) == "2026-11-10T00:00:00Z"


def test_auto_uses_the_saved_position():
    assert resolve_since("auto", "2026-11-17T22:09:32Z") == "2026-11-17T22:09:32Z"


@pytest.mark.parametrize("saved", [None, "", "1970-01-01T00:00:00Z"])
def test_auto_without_a_real_position_is_an_error(saved):
    with pytest.raises(ValueError):
        resolve_since("auto", saved)


def test_position_stays_at_newest_when_everything_was_sent():
    assert next_position("2026-11-17T22:09:32Z", hit_limit=False) == "2026-11-17T22:09:32Z"


def test_position_steps_back_one_second_when_stopped_on_the_limit():
    assert next_position("2026-11-17T22:09:32Z", hit_limit=True) == "2026-11-17T22:09:31Z"


def test_normalize_accepts_space_or_t_format():
    assert normalize("2026-11-17 22:09:32") == "2026-11-17T22:09:32Z"
    assert normalize("2026-11-17T22:09:32Z") == "2026-11-17T22:09:32Z"


def test_lookback_goes_back_by_the_given_hours():
    assert with_lookback("2026-11-24T00:10:00Z", 24) == "2026-11-23T00:10:00Z"


def test_lookback_zero_changes_nothing():
    assert with_lookback("2026-11-24T00:10:00Z", 0) == "2026-11-24T00:10:00Z"


def test_lookback_covers_the_reversal_that_overtook_the_next_day():
    # a reversal stamped 2 hours after its payment pushed the saved position to 00:10 on 24 Nov;
    # the next day's first payment (00:00:11) is older than that and was missed until we added the lookback
    saved = "2026-11-24T00:10:00Z"
    assert "2026-11-24T00:00:11Z" < saved
    assert with_lookback(saved, 24) < "2026-11-24T00:00:11Z"


def test_position_takes_a_newer_candidate():
    assert forward("2026-11-25T01:00:00Z", "2026-11-24T22:21:45Z") == "2026-11-25T01:00:00Z"


def test_position_never_moves_backwards():
    assert forward("2026-11-23T22:00:00Z", "2026-11-24T22:21:45Z") == "2026-11-24T22:21:45Z"


def test_position_with_nothing_saved_takes_the_candidate():
    assert forward("2026-11-24T22:21:45Z", None) == "2026-11-24T22:21:45Z"
