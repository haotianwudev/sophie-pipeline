"""When the SPX snapshot ETL captures a session, and when it refuses to write (offline: feed and DB faked)."""

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from src.agents import spx_option_snapshot as etl

ET = ZoneInfo("America/New_York")


def at(y, m, d, hh, mm=0):
    return datetime(y, m, d, hh, mm, tzinfo=ET)


@pytest.mark.parametrize("now, due", [
    (at(2026, 12, 23, 17), True),     # full day, the 17:00 run
    (at(2026, 12, 23, 14), False),    # full day, the 14:00 run: market still open
    (at(2026, 12, 24, 14), True),     # half day (13:00 close), the 14:00 run
    (at(2026, 12, 24, 13, 30), False),  # half day, before close + 45 min
    (at(2026, 12, 25, 17), False),    # Christmas
    (at(2026, 12, 26, 17), False),    # Saturday
])
def test_capture_due(now, due):
    assert etl.capture_due(now)[0] is due


def test_half_day_close_is_known():
    assert etl.session_close(at(2026, 11, 27, 0).date()).hour == 13
    assert etl.session_close(at(2026, 11, 30, 0).date()).hour == 16


def _payload(bid):
    return {"spot_price": 6000.0, "cboe_timestamp": "2026-12-24 17:00:00", "expirations": [],
            "contracts": [{"bid": bid, "ask": bid, "expiration": "2026-12-31"} for _ in range(10)]}


@pytest.fixture
def no_db(monkeypatch):
    def boom():
        raise AssertionError("must not touch the database")
    monkeypatch.setattr(etl, "get_db_connection", boom)


def test_a_cleared_book_on_a_half_day_is_skipped_and_writes_nothing(monkeypatch, no_db):
    monkeypatch.setattr(etl, "fetch_cboe_spx_raw", lambda: _payload(0.0))
    monkeypatch.setattr(etl, "today_eastern", lambda: at(2026, 12, 24, 0).date())
    r = etl.run_etl(now=at(2026, 12, 24, 17))
    assert r["status"] == "skipped" and "no live quotes" in r["reason"]


def test_a_cleared_book_on_a_full_day_fails(monkeypatch, no_db):
    monkeypatch.setattr(etl, "fetch_cboe_spx_raw", lambda: _payload(0.0))
    monkeypatch.setattr(etl, "today_eastern", lambda: at(2026, 12, 23, 0).date())
    r = etl.run_etl(now=at(2026, 12, 23, 17))
    assert r["status"] == "failed"


def test_the_early_trigger_on_a_full_day_skips_before_fetching(monkeypatch, no_db):
    monkeypatch.setattr(etl, "fetch_cboe_spx_raw", lambda: pytest.fail("must not fetch"))
    r = etl.run_etl(now=at(2026, 12, 23, 14))
    assert r["status"] == "skipped" and "too early" in r["reason"]
