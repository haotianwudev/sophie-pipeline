"""Offline tests for the Medallion ETL manifest contract, Silver builders, and cashflow_vip 6,400-cap fix."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.tools import china_data as cd
from src.tools import china_silver as cs
from src.tools import etl_manifest as em


@pytest.fixture(autouse=True)
def world(tmp_path, monkeypatch):
    monkeypatch.setattr(cd, "DATA", tmp_path / "data")
    monkeypatch.setattr(cd, "STATE", tmp_path / "state")
    monkeypatch.setattr(cd.time, "sleep", lambda s: None)

    def no_network(*a, **k):
        raise AssertionError("a test reached for the network")

    monkeypatch.setattr(cd, "_open", no_network)
    monkeypatch.setattr(cd, "_relay_post", no_network)
    monkeypatch.setattr(cd, "ak", no_network)
    return tmp_path


def test_manifest_fails_closed_and_verifies_hash():
    f = cd.DATA / "bronze" / "sample.parquet"
    f.parent.mkdir(parents=True)
    f.write_bytes(b"hello")
    with pytest.raises(em.ContractError, match="min_rows"):
        em.write_manifest(cd.DATA, dataset="cn-test", layer="bronze", asof="2026-12-31", source="fake",
                          artifacts=[{"path": f, "rows": 1}], checks={"min_rows": False})
    assert not em.manifest_path(cd.DATA, "cn-test", "2026-12-31").exists()

    p = em.write_manifest(cd.DATA, dataset="cn-test", layer="bronze", asof="2026-12-31", source="fake",
                          artifacts=[{"path": f, "rows": 1}], checks={"min_rows": True})
    assert p.is_file()
    man = em.require_ready(cd.DATA, "cn-test", "2026-12-31", verify_hashes=True)
    assert man["layer"] == "bronze" and man["artifacts"][0]["rows"] == 1

    f.write_bytes(b"tampered")
    with pytest.raises(em.ContractError, match="checksum mismatch"):
        em.require_ready(cd.DATA, "cn-test", "2026-12-31", verify_hashes=True)
    with pytest.raises(em.ContractError, match="not ready"):
        em.require_ready(cd.DATA, "cn-test", "2027-01-04")


def _seed_qlib_bronze(root: Path):
    ts = root / "cn_tushare"
    (ts / "daily").mkdir(parents=True)
    (ts / "adj_factor").mkdir(parents=True)
    days = ["20261228", "20261229", "20261230", "20261231"]
    pd.DataFrame({"cal_date": [*days, "20270104"], "is_open": 1}).to_parquet(ts / "trade_cal.parquet")
    # 600519.SH splits/dividends on 2026-12-30 (adj_factor doubles from 2.0 to 4.0)
    daily_rows = {
        "20261228": [("600519.SH", 100.0, 102.0, 99.0, 100.0, 0.0, 10.0, 100.0), ("000001.SZ", 10.0, 10.5, 9.8, 10.0, 0.0, 50.0, 50.0)],
        "20261229": [("600519.SH", 101.0, 104.0, 100.0, 102.0, 2.0, 20.0, 206.0), ("000001.SZ", 10.0, 10.2, 9.9, 10.1, 1.0, 40.0, 40.4)],
        "20261230": [("600519.SH", 51.0, 53.0, 50.0, 52.0, 1.9608, 40.0, 208.0), ("000001.SZ", 10.1, 10.3, 10.0, 10.2, 0.9901, 30.0, 30.6)],
        "20261231": [("600519.SH", 52.0, 54.0, 51.5, 53.0, 1.9231, 35.0, 185.5), ("000001.SZ", 10.2, 10.4, 10.1, 10.3, 0.9804, 25.0, 25.75)],
    }
    adj_rows = {
        "20261228": [("600519.SH", 2.0), ("000001.SZ", 1.0)],
        "20261229": [("600519.SH", 2.0), ("000001.SZ", 1.0)],
        "20261230": [("600519.SH", 4.0), ("000001.SZ", 1.0)],
        "20261231": [("600519.SH", 4.0), ("000001.SZ", 1.0)],
    }
    for d in days:
        pd.DataFrame(daily_rows[d], columns=["ts_code", "open", "high", "low", "close", "pct_chg", "vol", "amount"]).assign(trade_date=d).to_parquet(ts / "daily" / f"{d}.parquet")
        pd.DataFrame(adj_rows[d], columns=["ts_code", "adj_factor"]).assign(trade_date=d).to_parquet(ts / "adj_factor" / f"{d}.parquet")
    idx = []
    for code, base in (("000300.SH", 4000.0), ("000905.SH", 6000.0), ("000852.SH", 5800.0)):
        for i, d in enumerate(days):
            c = base + i * 10
            idx.append((code, d, c, c, c + 5, c - 5, 0.25, 100.0, 1000.0))
    pd.DataFrame(idx, columns=["ts_code", "trade_date", "open", "close", "high", "low", "pct_chg", "vol", "amount"]).to_parquet(ts / "index_daily.parquet")
    w = [
        ("000300.SH", "600519.SH", "20261228", 1.0),
        ("000300.SH", "000001.SZ", "20261231", 1.0),
        ("000905.SH", "000001.SZ", "20261231", 1.0),
        ("000852.SH", "000001.SZ", "20261231", 1.0),
    ]
    pd.DataFrame(w, columns=["index_code", "con_code", "trade_date", "weight"]).to_parquet(ts / "index_weight.parquet")


def test_silver_build_qlib_binary_roundtrip_and_atomic_swap():
    _seed_qlib_bronze(cd.DATA)
    rel = cs.build_qlib(cd.DATA, "2026-12-31", start="2026-12-28", min_stocks_on_asof=2)
    assert rel["target_trade_date"] == "2026-12-31" and rel["days"] == 4 and rel["stocks_on_asof"] == 2
    q = cd.DATA / "cn_paper" / "qlib"
    cal = (q / "calendars" / "day.txt").read_text().splitlines()
    assert cal == ["2026-12-28", "2026-12-29", "2026-12-30", "2026-12-31"]
    assert "2027-01-04" in (q / "calendars" / "day_future.txt").read_text().splitlines()

    def read_bin(sym, field):
        arr = np.fromfile(q / "features" / sym.lower() / f"{field}.day.bin", dtype="<f4")
        return int(arr[0]), arr[1:]

    i0, close = read_bin("SH600519", "close")
    _, factor = read_bin("SH600519", "factor")
    _, vol = read_bin("SH600519", "volume")
    _, amt = read_bin("SH600519", "amount")
    _, vwap = read_bin("SH600519", "vwap")
    assert i0 == 0 and close[0] == pytest.approx(1.0)
    # Raw close & raw volume round-trip exactly across the split/dividend jump.
    assert np.allclose(close / factor, [100.0, 102.0, 52.0, 53.0], rtol=1e-5)
    assert np.allclose(vol * factor, [10.0, 20.0, 40.0, 35.0], rtol=1e-5)
    assert np.allclose(amt, [100.0, 206.0, 208.0, 185.5], rtol=1e-5)
    assert vwap[3] / factor[3] == pytest.approx(185.5 * 10.0 / 35.0, rel=1e-5)

    # CSI 300 constituent interval switches without look-ahead (600519 leaves on 2026-12-31).
    csi300 = (q / "instruments" / "csi300.txt").read_text().splitlines()
    assert "SH600519\t2026-12-28\t2026-12-30" in csi300
    assert "SZ000001\t2026-12-31\t2026-12-31" in csi300
    assert (q / "instruments" / "csi1000.txt").exists()
    assert (q / "features" / "sh000852" / "close.day.bin").exists()
    assert em.require_ready(cd.DATA, "cn-qlib", "2026-12-31")["layer"] == "silver"

    # Missing a day fails closed and keeps the previous live qlib untouched.
    (cd.DATA / "cn_tushare" / "daily" / "20261229.parquet").unlink()
    with pytest.raises(em.ContractError, match="no_missing_daily_days"):
        cs.build_qlib(cd.DATA, "2026-12-31", start="2026-12-28", min_stocks_on_asof=2)
    assert (q / "features" / "sh600519" / "close.day.bin").exists()


def test_silver_sectors_hk_and_values():
    ts = cd.DATA / "cn_tushare"
    ts.mkdir(parents=True)
    # Sectors: valid mapping works; unknown L1 fails closed.
    pd.DataFrame({
        "ts_code": ["600519.SH", "000001.SZ"],
        "l1_code": ["801120.SI", "801780.SI"],
        "l1_name": ["食品饮料", "银行"],
        "in_date": ["20010827", "19910403"],
        "out_date": [None, None],
    }).to_parquet(ts / "sw_members.parquet")
    r = cs.build_sectors(cd.DATA, "2026-12-31", min_rows=2)
    assert r["rows"] == 2
    sec = pd.read_parquet(cd.DATA / "cn_paper" / "sectors.parquet")
    assert set(sec["industry_code"].str[:2]) == {"34", "48"}
    assert em.require_ready(cd.DATA, "cn-sectors", "2026-12-31")["layer"] == "silver"

    pd.DataFrame({"ts_code": ["600519.SH"], "l1_code": ["899999.SI"], "l1_name": ["未知"], "in_date": ["20200101"], "out_date": [None]}).to_parquet(ts / "sw_members.parquet")
    with pytest.raises(em.ContractError, match="unmapped"):
        cs.build_sectors(cd.DATA, "2026-12-31", min_rows=1)

    # HK merge: historical base stays untouched; hk_tradecal respects holiday closure.
    (cd.DATA / "cn_flows" / "h_price").mkdir(parents=True)
    pd.DataFrame({"h": ["00941", "06837"], "a": ["SH600941", "SH600837"]}).to_parquet(cd.DATA / "cn_flows" / "ah_match.parquet")
    pd.DataFrame({"date": ["2026-12-29"], "open": [80.0], "high": [81.0], "low": [79.0], "close": [80.5], "volume": [10.0], "amount": [800.0]}).to_parquet(cd.DATA / "cn_flows" / "h_price" / "00941.parquet")
    (ts / "hk_daily").mkdir()
    pd.DataFrame({"ts_code": ["00941.HK"], "trade_date": ["20261230"], "open": [80.0], "high": [81.0], "low": [79.0], "close": [80.6], "vol": [20.0], "amount": [1600.0]}).to_parquet(ts / "hk_daily" / "20261230.parquet")
    pd.DataFrame({"cal_date": ["20261230", "20261231"], "is_open": [1, 0]}).to_parquet(ts / "hk_tradecal.parquet")
    hr = cs.merge_hk_prices(cd.DATA, "2026-12-31")
    assert hr["fresh_active"] == 1 and hr["active_total"] == 1 and hr["hk_target"] == "2026-12-30"
    assert len(pd.read_parquet(cd.DATA / "cn_paper" / "h_price" / "00941.parquet")) == 2
    assert len(pd.read_parquet(cd.DATA / "cn_flows" / "h_price" / "00941.parquet")) == 1  # base immutable

    # Values: extracted once from daily_basic and never overwritten.
    (ts / "daily_basic").mkdir()
    pd.DataFrame({"ts_code": ["600519.SH", "000001.SZ"], "pb": [8.0, 0.5], "close": [1500.0, 12.0]}).to_parquet(ts / "daily_basic" / "20261231.parquet")
    vr = cs.extract_values(cd.DATA, "2026-12-31", min_rows=2)
    assert vr == {"rows": 2, "reused": False}
    vr2 = cs.extract_values(cd.DATA, "2026-12-31", min_rows=2)
    assert vr2["reused"] is True
    assert em.require_ready(cd.DATA, "cn-values", "2026-12-31")["layer"] == "silver"


def test_ts_all_paginates_cashflow_vip_at_6400_and_self_heals(monkeypatch):
    asked = []

    def fake_ts(api_name, fields="", pause=cd.XUNXIAOTONG_PAUSE, timeout=60, **params):
        off = params.get("offset", 0)
        asked.append((api_name, params.get("period"), off))
        total = 9337 if api_name == "cashflow_vip" else 10
        left = max(0, total - off)
        n = min(6400, left) if api_name == "cashflow_vip" else left
        return pd.DataFrame({"ts_code": [f"{i:06d}.SZ" for i in range(off, off + n)]})

    monkeypatch.setattr(cd, "ts", fake_ts)
    df = cd.ts_all("cashflow_vip", period="20251231")
    assert len(df) == 9337 and asked == [("cashflow_vip", "20251231", 0), ("cashflow_vip", "20251231", 6400)]

    # Self-heal existing truncated 6,400-row cashflow_vip file on disk.
    bad = cd.DATA / "cn_tushare" / "cashflow_vip" / "20251231.parquet"
    bad.parent.mkdir(parents=True)
    pd.DataFrame({"ts_code": [f"{i:06d}.SZ" for i in range(6400)]}).to_parquet(bad)
    monkeypatch.setenv("CN_TUSHARE_VIP_START", "2025-12-31")
    msg = cd.tushare_vip_statements(now=pd.Timestamp("2026-05-01"))
    assert "1 truncated files healed" in msg
    assert len(pd.read_parquet(bad)) == 9337
    kept = list((cd.DATA / "cn_superseded").rglob("20251231.parquet"))
    assert len(kept) == 1 and len(pd.read_parquet(kept[0])) == 6400


def test_bronze_hk_and_fx_emit_manifests(monkeypatch):
    monkeypatch.setattr(cd, "_LAST_HK_DAILY_CALL", 0.0)
    monkeypatch.setenv("CN_ASOF", "2026-12-31")
    monkeypatch.setenv("CN_TUSHARE_HK_START", "20261231")

    def fake_ts(api_name, fields="", **params):
        if api_name == "hk_tradecal":
            dates = sorted({*[f"2026{m:02d}{d:02d}" for m in range(1, 13) for d in range(1, 29)], "20261230", "20261231"})
            extra = [f"2023{m:02d}{d:02d}" for m in range(1, 13) for d in range(1, 29)] + [f"2024{m:02d}{d:02d}" for m in range(1, 13) for d in range(1, 29)] + [f"2025{m:02d}{d:02d}" for m in range(1, 13) for d in range(1, 29)]
            return pd.DataFrame({"cal_date": extra + dates, "is_open": 1, "pretrade_date": "20261230"})
        if api_name == "hk_daily":
            return pd.DataFrame({"ts_code": [f"{i:05d}.HK" for i in range(1200)], "trade_date": [params["trade_date"]] * 1200,
                                 "open": 10.0, "high": 11.0, "low": 9.0, "close": 10.5, "vol": 100.0, "amount": 1050.0})
        raise AssertionError(api_name)

    monkeypatch.setattr(cd, "ts", fake_ts)
    assert "HK calendar" in cd.tushare_hk_tradecal()
    assert "1 new HK days" in cd.tushare_hk_daily()
    assert em.require_ready(cd.DATA, "cn-hk-daily", "2026-12-31")["layer"] == "bronze"

    dates = pd.bdate_range("2022-01-01", "2026-12-31").strftime("%Y-%m-%d").tolist()
    monkeypatch.setattr(cd, "ak", lambda name, **k: pd.DataFrame({"日期": dates, "港元": [85.4] * len(dates)}))
    assert "SAFE rates" in cd.fresh_fx()
    assert em.require_ready(cd.DATA, "cn-fx", "2026-12-31")["layer"] == "bronze"
    assert json.loads(em.manifest_path(cd.DATA, "cn-fx", "2026-12-31").read_text())["source"] == "akshare:fx_central_parity_safe"


def test_hk_daily_waits_longer_after_each_refusal(monkeypatch):
    """A 40203 waits and asks again, each wait longer; after the last wait a refusal still fails the step."""
    monkeypatch.setattr(cd, "_LAST_HK_DAILY_CALL", 0.0)
    monkeypatch.setenv("CN_ASOF", "2026-12-31")
    monkeypatch.setenv("CN_TUSHARE_HK_START", "20261231")
    slept = []
    monkeypatch.setattr(cd.time, "sleep", slept.append)
    (cd.DATA / "cn_tushare").mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"cal_date": ["20261230", "20261231"], "is_open": 1}).to_parquet(cd.DATA / "cn_tushare" / "hk_tradecal.parquet")
    calls = []

    def fake_ts(api_name, fields="", **params):
        calls.append(params["trade_date"])
        if len(calls) == 1:
            raise cd.Stop("XunXiaoTong hk_daily error 40203: 频率超限(1次/分钟)")
        return pd.DataFrame({"ts_code": [f"{i:05d}.HK" for i in range(1200)], "trade_date": [params["trade_date"]] * 1200, "close": 1.0})

    monkeypatch.setattr(cd, "ts", fake_ts)
    assert "1 new HK days" in cd.tushare_hk_daily()
    assert calls == ["20261231", "20261231"] and slept == [cd.HK_DAILY_RETRY_WAITS[0]]
    monkeypatch.setattr(cd, "ts", lambda *a, **k: (_ for _ in ()).throw(cd.Stop("XunXiaoTong hk_daily error 40203: again")))
    (cd.DATA / "cn_tushare" / "hk_daily" / "20261231.parquet").unlink()
    with pytest.raises(cd.Stop, match="40203"):
        cd.tushare_hk_daily()   # refused after every wait: the step fails and the desk retries later
    assert slept[-3:] == list(cd.HK_DAILY_RETRY_WAITS)
