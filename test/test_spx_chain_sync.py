"""spx_chain_sync: the GCS -> local unified archive sync, offline (gcloud and Postgres faked)."""

import base64
import hashlib
from datetime import date

import pandas as pd
import pytest

from src.tools import spx_chain_sync as sync
from src.tools.spx_chain_schema import CANONICAL_COLUMNS


def live_chain(d: date, n: int = 40, root: str = "SPXW") -> pd.DataFrame:
    exp = pd.Timestamp(d) + pd.Timedelta(days=30)
    return pd.DataFrame({
        "root": root, "symbol": [f"SPXW{i}" for i in range(n)], "expiration": exp.strftime("%Y-%m-%d"),
        "strike": [5000.0 + 5 * (i // 2) for i in range(n)], "type": ["CALL", "PUT"] * (n // 2),
        "bid": 1.0, "ask": 1.2, "last": 1.1, "iv": 0.2, "delta": 0.3, "gamma": 0.01, "theta": -0.5,
        "vega": 2.0, "rho": 0.1, "volume": 10, "open_interest": 100, "theo": 1.1, "change": 0.0,
        "percent_change": 0.0, "prev_day_close": 1.1, "last_trade_time": "16:00",
    })


def md5(path) -> str:
    return base64.b64encode(hashlib.md5(path.read_bytes()).digest()).decode()


@pytest.fixture
def world(tmp_path, monkeypatch):
    """A fake bucket (a folder) behind list_bucket/_download, and the sync's paths under tmp_path."""
    bucket = tmp_path / "bucket"
    for name in ("MIRROR", "UNIFIED", "SYNC_DIR"):
        monkeypatch.setattr(sync, name, tmp_path / name.lower())
    monkeypatch.setattr(sync, "MANIFEST", tmp_path / "sync_dir" / "manifest.json")
    monkeypatch.setattr(sync, "STATUS", tmp_path / "sync_dir" / "sync_status.json")

    def put(d: date, df: pd.DataFrame):
        f = bucket / f"spx_chain_{d.isoformat()}.parquet"
        f.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(f, index=False)

    def listing():
        return {sync.day_of(f.name): {"name": f.name, "md5": md5(f), "size": f.stat().st_size, "generation": "1"}
                for f in bucket.glob("*.parquet")}

    downloads = []
    monkeypatch.setattr(sync, "list_bucket", listing)
    monkeypatch.setattr(sync, "_download", lambda name, dest: (downloads.append(name),
                                                               dest.write_bytes((bucket / name).read_bytes())))
    monkeypatch.setattr(sync, "snapshot_spots", lambda: {D1: 6001.0, D2: 6002.0, D3: 6003.0})
    return put, downloads, tmp_path


def sessions(*days):
    return lambda start, end: [d for d in days if start <= d <= end]


D1, D2, D3 = date(2026, 12, 21), date(2026, 12, 22), date(2026, 12, 23)


def test_pulls_publishes_and_is_idempotent(world):
    put, downloads, tmp = world
    put(D1, live_chain(D1)); put(D2, live_chain(D2))
    s = sync.sync_live_chain(sessions=sessions(D1, D2))
    assert s["ok"] and s["pulled"] == [D1.isoformat(), D2.isoformat()] and s["local_latest"] == D2.isoformat()
    out = pd.read_parquet(sync.unified_path(D2))
    assert list(out.columns) == CANONICAL_COLUMNS
    assert (out["source"] == "cboe_live").all() and (out["dte"] == 30).all() and (out["biz_date"] == D2).all()
    assert (out["underlying_price"] == 6002.0).all()
    assert not list((tmp / "unified").rglob("*.tmp"))

    again = sync.sync_live_chain(sessions=sessions(D1, D2))
    assert again["pulled"] == [] and again["published"] == [] and len(downloads) == 2


def test_dry_run_writes_nothing(world):
    put, downloads, tmp = world
    put(D1, live_chain(D1))
    s = sync.sync_live_chain(dry_run=True, sessions=sessions(D1))
    assert s["pulled"] == [D1.isoformat()] and downloads == []
    assert not (tmp / "unified").exists() and not (tmp / "sync_dir").exists()


def test_changed_upstream_keeps_the_old_copy(world):
    put, _, tmp = world
    put(D1, live_chain(D1))
    sync.sync_live_chain(sessions=sessions(D1))
    put(D1, live_chain(D1, n=44))
    s = sync.sync_live_chain(sessions=sessions(D1))
    assert s["changed"] == [D1.isoformat()] and s["published"] == [D1.isoformat()]
    assert len(list((tmp / "sync_dir" / "superseded").glob("*.parquet"))) == 1
    assert len(pd.read_parquet(sync.unified_path(D1))) == 44


def test_capture_gap_and_quarantine(world):
    put, _, tmp = world
    put(D1, live_chain(D1)); put(D3, live_chain(D3, root="XSP"))
    s = sync.sync_live_chain(sessions=sessions(D1, D2, D3))
    assert not s["ok"] and s["capture_gaps"] == [D2.isoformat()]
    assert D3.isoformat() in s["quarantined"] and not sync.unified_path(D3).exists()
    assert (tmp / "sync_dir" / "quarantine" / f"{D3.isoformat()}.parquet").exists()
    assert "CAPTURE GAPS" in sync.format_status(s)
    assert s["summary"].startswith("local archive newest") and "never captured: 2026-12-22" in s["summary"]
    assert sync.last_status()["summary"] == s["summary"]


def test_thin_day_and_duplicates_are_refused():
    df = sync.to_canonical(live_chain(D1, n=10), D1)
    assert any("thin day" in p for p in sync.validate_day(df, D1, [100] * 10))
    dup = pd.concat([df, df.head(2)])
    assert any("duplicate" in p for p in sync.validate_day(dup, D1))
    assert sync.validate_day(df, D1, [12] * 10) == []


def test_auth_failure_is_reported_not_raised(world, monkeypatch):
    def denied():
        raise sync.SyncError("You do not currently have an active account selected. Please run gcloud auth login",
                             auth=True)
    monkeypatch.setattr(sync, "list_bucket", denied)
    s = sync.sync_live_chain()
    assert not s["ok"] and not s["auth_ok"] and "gcloud auth login" in sync.format_status(s)


def test_calendar_failure_does_not_fail_the_sync(world):
    put, _, _ = world
    put(D1, live_chain(D1))

    def down(start, end):
        raise ConnectionError("db down")
    s = sync.sync_live_chain(sessions=down)
    assert s["ok"] and s["capture_gaps"] is None and any("skipped" in n for n in s["notes"])


def test_plugin_tools_reply_with_next_step(world, monkeypatch):
    from sophie_agent.deep import plugin

    put, _, _ = world
    put(D1, live_chain(D1))
    monkeypatch.setattr(sync, "spx_sessions", sessions(D1))
    status_tool, sync_tool = plugin.chain_tools()
    assert "never run" in status_tool.invoke({})
    reply = sync_tool.invoke({"dry_run": False})
    assert "OK" in reply and "Next:" in reply
    assert "local archive newest 2026-12-21" in status_tool.invoke({})


def test_a_day_without_quotes_is_quarantined_and_unpublished(world):
    put, _, _ = world
    put(D1, live_chain(D1))
    sync.sync_live_chain(sessions=sessions(D1))
    assert sync.unified_path(D1).exists()
    dead = live_chain(D1).assign(bid=0.0, ask=0.0)  # a half day captured after Cboe cleared the book
    put(D1, dead)
    s = sync.sync_live_chain(sessions=sessions(D1))
    assert "no live quotes" in s["quarantined"][D1.isoformat()][0]
    assert not sync.unified_path(D1).parent.exists() and s["local_latest"] is None


def test_a_repaired_day_is_left_alone(world):
    """A day the live capture missed or got wrong, repaired from ThetaData, is never replaced or removed,
    and stops counting as a gap or a quarantine."""
    from src.tools.spx_chain_schema import write_canonical_chain

    put, _, _ = world
    put(D1, live_chain(D1).assign(bid=0.0, ask=0.0))   # captured after the close
    put(D3, live_chain(D3))
    for d in (D1, D2):                                  # D2 never captured at all
        fix = sync.to_canonical(live_chain(d), d).assign(source="thetadata_backfill")
        write_canonical_chain(d, fix.to_dict(orient="records"), sync.UNIFIED)
    s = sync.sync_live_chain(sessions=sessions(D1, D2, D3))
    assert s["ok"] and s["quarantined"] == {} and s["capture_gaps"] == []
    assert s["repaired"] == {D1.isoformat(): "thetadata_backfill", D2.isoformat(): "thetadata_backfill"}
    assert (pd.read_parquet(sync.unified_path(D1))["bid"] > 0).all()
    assert s["local_latest"] == D3.isoformat() and "repaired from another source" in sync.format_status(s)


def test_spot_from_the_file_wins_and_a_failed_lookup_still_publishes(world, monkeypatch):
    put, _, _ = world
    put(D1, live_chain(D1).assign(underlying_price=5999.5))   # files written by the ETL from 2026-12-24
    put(D2, live_chain(D2))

    def down():
        raise ConnectionError("db down")
    monkeypatch.setattr(sync, "snapshot_spots", down)
    s = sync.sync_live_chain(sessions=sessions(D1, D2))
    assert s["published"] == [D1.isoformat(), D2.isoformat()] and any("spot lookup failed" in n for n in s["notes"])
    assert (pd.read_parquet(sync.unified_path(D1))["underlying_price"] == 5999.5).all()
    assert pd.read_parquet(sync.unified_path(D2))["underlying_price"].isna().all()
