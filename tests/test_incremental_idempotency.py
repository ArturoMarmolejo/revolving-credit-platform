"""Incremental extract guarantees, proven without Docker:
1. the watermark is saved only after success,
2. a rerun of the same watermark overwrites the same files (no duplicates),
3. a late row is missed without a lookback and caught with one,
4. the watermark never moves backward."""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from extract.control import SqliteControl, DEFAULT_WM          # noqa: E402
from extract.run_extract import extract_resource               # noqa: E402

SRC, RES = "credit-api", "payments"


def row(i, ts):
    return {"payment_id": f"P{i}", "updated_at": ts}


BASE = [row(1, "2026-11-01T00:00:01Z"), row(2, "2026-11-01T00:00:02Z"),
        row(3, "2026-11-01T00:00:03Z"), row(4, "2026-11-01T00:00:04Z")]
LATE = row(9, "2026-11-01T00:00:02Z")      # stamped 00:00:02, written to the source after the first run


class MemSink:
    def __init__(self):
        self.files = {}

    def write(self, path, text):
        self.files[path] = text


class FakeClient:
    """Serves rows newer than updated_since, two per page; can fail on a chosen page."""
    def __init__(self, rows, fail_on_page=None):
        self.rows, self.fail_on_page, self.retries_used = rows, fail_on_page, 0

    def pages(self, resource, updated_since="", first=5000):
        data = sorted((r for r in self.rows if r["updated_at"] > updated_since),
                      key=lambda r: r["updated_at"])
        for n, i in enumerate(range(0, len(data), 2)):
            if self.fail_on_page == n:
                raise RuntimeError("boom")
            yield (None if n == 0 else f"c{n}"), {"api_version": "v1", "data": data[i:i + 2]}


def payloads(sink):
    return {p: json.loads(t)["payload"] for p, t in sink.files.items()}


def test_failed_run_keeps_the_watermark_and_the_retry_overwrites_the_same_files():
    control, sink = SqliteControl(":memory:"), MemSink()
    with pytest.raises(RuntimeError):
        extract_resource(FakeClient(BASE, fail_on_page=1), sink, control, RES, "run1")
    assert control.get(SRC, RES)[0] == DEFAULT_WM                # not advanced
    assert control.con.execute("SELECT status FROM extract_control").fetchone()[0] == "FAILED"
    after_failure = set(sink.files)                              # page 0 was written before the crash

    extract_resource(FakeClient(BASE), sink, control, RES, "run2")
    assert control.get(SRC, RES)[0] == "2026-11-01T00:00:04Z"    # advanced only after success
    assert after_failure <= set(sink.files)                      # the retry reused page 0's file
    assert len(sink.files) == 2                                  # 4 rows, 2 pages, no duplicates


def test_rerunning_the_same_watermark_gives_identical_files():
    control, sink = SqliteControl(":memory:"), MemSink()
    extract_resource(FakeClient(BASE), sink, control, RES, "run1")
    first = payloads(sink)
    control.quarantine(SRC, RES, DEFAULT_WM)                     # roll the watermark back, as in a backfill
    control.release(SRC, RES)
    extract_resource(FakeClient(BASE), sink, control, RES, "run2")
    assert payloads(sink) == first                               # same paths, same content


@pytest.mark.parametrize("lookback, caught", [(0, False), (1, True)])
def test_late_row_is_caught_only_with_a_lookback(lookback, caught):
    control, sink = SqliteControl(":memory:"), MemSink()
    extract_resource(FakeClient(BASE), sink, control, RES, "run1")
    out = extract_resource(FakeClient(BASE + [LATE]), sink, control, RES, "run2", lookback_hours=lookback)
    seen = any("P9" in t for t in sink.files.values())
    assert seen is caught
    assert (out["rows"] > 0) is caught


def test_the_watermark_never_moves_backward():
    control, sink = SqliteControl(":memory:"), MemSink()
    extract_resource(FakeClient(BASE), sink, control, RES, "run1")
    extract_resource(FakeClient(BASE + [LATE]), sink, control, RES, "run2", lookback_hours=24)
    assert control.get(SRC, RES)[0] == "2026-11-01T00:00:04Z"    # the re-read old rows did not pull it back