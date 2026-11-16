from extract.run_extract import shift_back


def test_shift_back_hours():
    assert shift_back("2026-11-07T00:12:22Z", 24) == "2026-11-06T00:12:22Z"


def test_zero_hours_changes_nothing():
    assert shift_back("2026-11-07T00:12:22Z", 0) == "2026-11-07T00:12:22Z"


def test_initial_watermark_untouched():
    assert shift_back("1970-01-01T00:00:00Z", 24) == "1970-01-01T00:00:00Z"
