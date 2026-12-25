"""The equity panel (src/tools/equity_panel): EDGAR rules, cleaning checks and the whole sync, offline."""

from __future__ import annotations

import pandas as pd
import pytest

from src.tools.equity_panel import clean, edgar, norm_symbol, sync


def _fact(val, end, filed, form="10-K", start=None, accn="a1"):
    e = {"val": val, "end": end, "filed": filed, "form": form, "accn": accn}
    if start:
        e["start"] = start
    return e


def test_norm_symbol():
    assert norm_symbol(" brk.b ") == "BRK-B" and norm_symbol("BF/B") == "BF-B" and norm_symbol("AAPL") == "AAPL"


def test_edgar_keeps_only_what_was_known_when():
    facts = {"facts": {"us-gaap": {
        "StockholdersEquity": {"units": {"USD": [
            # the FY2023 10-K repeats FY2022's balance: only its own period counts
            _fact(100, "2023-12-31", "2024-02-10", accn="k23"), _fact(90, "2022-12-31", "2024-02-10", accn="k23"),
            _fact(80, "2022-12-31", "2023-02-10", accn="k22"),
            # a later amendment of the older year must not replace the newer figure
            _fact(85, "2022-12-31", "2024-03-01", form="10-K/A", accn="k22a"),
            _fact(110, "2024-03-31", "2024-05-01", form="10-Q", accn="q1"),
            _fact(1, "2024-06-30", "2024-08-01", form="8-K", accn="x"),  # not a 10-K / 10-Q
        ]}},
        "NetIncomeLoss": {"units": {"USD": [
            _fact(12, "2023-12-31", "2024-02-10", start="2023-01-01", accn="k23"),
            _fact(3, "2024-03-31", "2024-05-01", form="10-Q", start="2024-01-01", accn="q1"),  # a quarter: not annual
        ]}},
        "Revenues": {"units": {"USD": [_fact(50, "2022-12-31", "2023-02-10", start="2022-01-01", accn="k22")]}},
        "RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": [
            _fact(55, "2022-12-31", "2023-02-10", start="2022-01-01", accn="k22"),  # lower priority, same filing
            _fact(60, "2023-12-31", "2024-02-10", start="2023-01-01", accn="k23"),  # the only tag that year
        ]}},
    }}}
    rows = edgar.facts_to_rows(facts, "XYZ", cik=7)
    eq = rows[rows.field == "equity"].sort_values("available")
    assert eq.value.tolist() == [80, 100, 110]  # FY22, FY23, Q1 24; the comparative 90 and the amendment 85 dropped
    assert eq.available.iloc[0] == pd.Timestamp("2023-02-11")  # filed + 1 day
    ni = rows[rows.field == "net_income"]
    assert ni.value.tolist() == [12]
    rev = rows[rows.field == "revenue"].sort_values("available")
    assert rev.value.tolist() == [50, 60]  # Revenues preferred for FY22, the other tag fills FY23
    assert set(rows.columns) == set(edgar.COLUMNS) and (rows.symbol == "XYZ").all()


def test_cleaning_checks_count_what_they_touch():
    d = pd.bdate_range("2020-01-01", periods=12)
    close = [10, 10.1, 10.2, 30.0, 10.3, 10.4, 10.5, 10.5, 10.5, 10.5, 10.5, 10.5]
    df = pd.DataFrame({"date": d, "symbol": "AAA", "open": close, "high": close, "low": close,
                       "close": close, "volume": [100] * 6 + [0] * 6, "factor": 1.0})
    df.loc[1, "high"] = 9.0  # below the close: repaired
    df = pd.concat([df, df.iloc[[0]], pd.DataFrame([{"date": d[0], "symbol": "BBB", "open": 1, "high": 1, "low": 1,
                                                     "close": -1, "volume": 1, "factor": 1.0}])], ignore_index=True)
    out, res = clean.run(df, clean.BAR_CHECKS)
    by = {r.name: r for r in res}
    assert by["bad_price"].rows == 1 and by["duplicate_bar"].rows == 1
    assert by["ohlc_inconsistent"].rows == 1 and out.loc[out.date == d[1], "high"].iloc[0] == pytest.approx(10.1)
    assert by["spike_reversal"].rows == 1 and d[3] not in set(out.date)
    assert by["stale_price"].rows >= 4 and by["zero_volume"].action == "flagged"
    mem = pd.DataFrame({"symbol": ["A", "B", "C"], "start": pd.to_datetime(["2001-01-01", "2010-01-01", "2010-05-01"]),
                        "end": pd.to_datetime(["2003-01-01", None, "2010-01-01"])})
    m2, res = clean.run(mem, [clean.bad_interval, clean.make_before_panel("2005-01-01")])
    assert m2.symbol.tolist() == ["B"] and [r.rows for r in res] == [1, 1]
    # a former member (left 2012) whose prices start in 2015: the ticker was reused; a current member is kept
    members = pd.DataFrame({"symbol": ["OLD", "NOW"], "start": pd.to_datetime(["2006-01-01", "2006-01-01"]),
                            "end": pd.to_datetime(["2012-01-01", None])})
    bars = pd.DataFrame({"symbol": ["OLD", "NOW"], "date": pd.to_datetime(["2015-01-02", "2015-01-02"])})
    kept, r = clean.make_reused_ticker(members)(bars)
    assert kept.symbol.tolist() == ["NOW"] and r.rows == 1 and r.examples == ["OLD"]


def test_sync_builds_publishes_and_reports(tmp_path):
    days = pd.bdate_range("2020-01-01", periods=30)

    def prices(symbols, start):
        rows = []
        for s in symbols:
            if s == "GONE":  # delisted: yfinance has nothing
                continue
            for i, day in enumerate(days):
                c = 100 + i
                rows.append({"date": day, "symbol": s, "open": c, "high": c + 1, "low": c - 1, "close": c,
                             "adj_close": c * 0.5, "volume": 1000})
        return pd.DataFrame(rows)

    membership = lambda: pd.DataFrame({  # noqa: E731
        "symbol": ["AAA", "BBB", "GONE"], "company": ["A", "B", "G"],
        "start": pd.to_datetime(["2000-01-01", "2020-01-10", "2019-01-01"]), "end": pd.to_datetime([None, None, "2020-01-15"])})
    sectors = lambda: pd.DataFrame({"symbol": ["AAA", "BBB"], "sector": ["Tech", "Energy"], "cik": pd.array([1, 2], dtype="Int64")})  # noqa: E731
    facts = {1: {"facts": {"us-gaap": {"Assets": {"units": {"USD": [_fact(500, "2019-12-31", "2020-01-20", accn="k")]}}}}},
             2: {"facts": {}}}
    m = sync.sync_equity_panel(fetch_membership=membership, fetch_sectors=sectors, fetch_ciks=lambda: {},
                               fetch_prices=prices, fetch_facts=lambda cik: facts[cik], log=lambda *_: None,
                               panel=tmp_path / "equity_panel", sync_dir=tmp_path / "sync")
    panel = tmp_path / "equity_panel"
    bars = pd.read_parquet(panel / "bars")
    aaa = bars[bars.symbol == "AAA"].sort_values("date")
    assert aaa.close.iloc[0] == pytest.approx(50) and aaa.factor.iloc[0] == pytest.approx(0.5)  # adjusted
    assert aaa.volume.iloc[0] == pytest.approx(2000) and aaa.sector.iloc[0] == "Tech"
    assert "SPY" in set(bars.symbol)
    fund = pd.read_parquet(panel / "fundamentals" / "fundamentals.parquet")
    assert fund.symbol.tolist() == ["AAA"] and fund.available.iloc[0] == pd.Timestamp("2020-01-21")
    mem = pd.read_parquet(panel / "membership" / "membership.parquet")
    assert set(mem["index"]) == {"sp500"} and mem.loc[mem.symbol == "AAA", "start"].iloc[0] == pd.Timestamp("2005-01-01")
    c = m["counts"]
    assert c["members"] == 3 and c["members_without_prices"] == 1 and c["symbols_with_fundamentals"] == 1
    assert len(m["files"]) == 3 and len(m["hash"]) == 16 and not m["errors"]
    assert (tmp_path / "sync" / "edgar" / "1.parquet").is_file()  # the facts cache
    assert sync.last_status(tmp_path / "sync")["hash"] == m["hash"]
    assert m["ok"] and m["synced_at"] and "1 members without prices" in m["summary"]
    text = sync.format_status(m)
    assert "1 without prices" in text and "Survivors only" in text and "assets 1" in text
    # rebuild: same inputs, same files, same hash; no .tmp/.old left behind
    m2 = sync.sync_equity_panel(fetch_membership=membership, fetch_sectors=sectors, fetch_ciks=lambda: {},
                                fetch_prices=prices, fetch_facts=lambda cik: facts[cik], log=lambda *_: None,
                                panel=panel, sync_dir=tmp_path / "sync")
    assert m2["hash"] == m["hash"] and sorted(p.name for p in tmp_path.iterdir()) == ["equity_panel", "sync"]
    # a trial run keeps only the first N of today's members
    m3 = sync.sync_equity_panel(limit=1, fundamentals=False, fetch_membership=membership, fetch_sectors=sectors,
                                fetch_prices=prices, log=lambda *_: None, panel=tmp_path / "p3", sync_dir=tmp_path / "s3")
    assert m3["counts"]["members"] == 1 and m3["counts"]["fundamental_rows"] == 0


def test_plugin_tools_reply_with_next_step(monkeypatch):
    from sophie_agent.deep import plugin

    m = {"index": "sp500", "built_at": "now", "hash": "h", "counts": {"symbols_with_prices": 2, "bar_rows": 10,
         "members": 3, "member_periods": 3, "members_without_prices": 1, "fundamental_rows": 0,
         "symbols_with_fundamentals": 0, "fields": {}}, "checks": {}, "errors": [], "survivorship": "Survivors only."}
    monkeypatch.setattr(sync, "last_status", lambda *a: None)
    monkeypatch.setattr(sync, "sync_equity_panel", lambda **kw: m)
    monkeypatch.setattr(sync, "register_with_sophie", lambda: ["sp500_bars", "sp500_fund", "sp500_membership"])
    status_tool, sync_tool = plugin.equity_tools()
    assert "not been built" in status_tool.invoke({}) and "equity_panel_sync" in status_tool.invoke({})
    reply = sync_tool.invoke({"limit": 2})
    assert "Registered datasets: sp500_bars" in reply and 'quant_setup("build_qlib_data"' in reply

    def no_sec(**kw):
        raise sync.sources.SourceError("SEC_USER_AGENT is not set")
    monkeypatch.setattr(sync, "sync_equity_panel", no_sec)
    _, sync_tool = plugin.equity_tools()
    assert sync_tool.invoke({}).startswith("Failed: SEC_USER_AGENT")
