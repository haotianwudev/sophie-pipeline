"""Build and publish the equity panel; register it with SOPHIE; report its status.

`sync_equity_panel()` runs the whole layer-1 pipeline (docs/equity-panel.md):

1. membership: ticker intervals -> cleaned periods from START (index `sp500`)
2. prices: yfinance for every member plus SPY -> adjusted OHLCV (close x Adj Close / Close; volume / factor),
   today's GICS sector joined (former members that left have none), cleaned (clean.BAR_CHECKS)
3. fundamentals: EDGAR company facts per CIK (cached a week) -> point-in-time rows (edgar.py), cleaned
4. write the panel to a temporary folder, hash every file, swap it in atomically, write the manifest

Each run rebuilds the whole panel (a POC choice: adjusted prices change when a dividend is paid, so an
append would mix adjustments). Network calls are parameters, so tests run offline.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import pandas as pd

from . import BENCHMARK, DATASETS, INDEX, MANIFEST, PANEL, QLIB_NAME, START, SYNC_DIR, clean, edgar, sources

SURVIVORSHIP = ("Survivors only: yfinance has no prices for delisted stocks, so index members that later "
                "disappeared are missing from the history (counted as members_without_prices). This flatters "
                "every backtest, short side most.")
FACTS_MAX_AGE_DAYS = 7


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def adjust(prices: pd.DataFrame) -> pd.DataFrame:
    """Raw OHLC + Adj Close -> adjusted OHLC, volume in adjusted shares, factor = adjusted / raw (qlib's convention)."""
    df = prices.copy()
    df["factor"] = (df["adj_close"] / df["close"]).where(df["close"] > 0)
    for c in ("open", "high", "low", "close"):
        df[c] = df[c] * df["factor"]
    df["volume"] = df["volume"] / df["factor"]
    return df.drop(columns=["adj_close"])


def _facts_rows(cik: int, symbols: list[str], fetch_facts: Callable, errors: list[str], sync_dir: Path) -> pd.DataFrame:
    """One company's point-in-time rows, from the week-old cache or EDGAR."""
    cache = sync_dir / "edgar" / f"{int(cik)}.parquet"
    fresh = cache.is_file() and (datetime.now().timestamp() - cache.stat().st_mtime) < FACTS_MAX_AGE_DAYS * 86400
    if fresh:
        rows = pd.read_parquet(cache)
    else:
        try:
            rows = edgar.facts_to_rows(fetch_facts(cik), symbol="", cik=int(cik))
        except Exception as exc:  # noqa: BLE001 - one company failing never stops the panel
            errors.append(f"EDGAR CIK {cik} ({', '.join(symbols)}): {exc}")
            return pd.DataFrame(columns=edgar.COLUMNS)
        cache.parent.mkdir(parents=True, exist_ok=True)
        rows.to_parquet(cache, index=False)
    # one CIK, several share classes (GOOG and GOOGL): the same figures under each symbol
    return pd.concat([rows.assign(symbol=s) for s in symbols], ignore_index=True) if len(rows) else rows


def sync_equity_panel(*, limit: int | None = None, start: str = START, fundamentals: bool = True,
                      fetch_membership: Callable = sources.fetch_membership, fetch_sectors: Callable = sources.fetch_sectors,
                      fetch_ciks: Callable = sources.fetch_ciks, fetch_prices: Callable = sources.fetch_prices,
                      fetch_facts: Callable = sources.fetch_companyfacts, log: Callable = print,
                      panel: Path = PANEL, sync_dir: Path = SYNC_DIR) -> dict:
    """Rebuild the panel and return its manifest. limit: only the first `limit` of today's members (alphabetical),
    for a quick trial run. fundamentals=False skips EDGAR. panel / sync_dir: where to write (tests)."""
    panel, sync_dir = Path(panel), Path(sync_dir)
    errors: list[str] = []
    checks: dict[str, list[dict]] = {}

    log("membership ...")
    mem = fetch_membership()
    mem["index"] = INDEX
    mem, res = clean.run(mem, [clean.bad_interval, clean.make_before_panel(start)])
    checks["membership"] = [r.as_dict() for r in res]
    if limit:
        keep = sorted(mem.loc[mem["end"].isna(), "symbol"].unique())[:limit]
        mem = mem[mem["symbol"].isin(keep)].reset_index(drop=True)
    members = sorted(mem["symbol"].unique())

    log("sectors ...")
    sectors = fetch_sectors()
    sector_of = dict(zip(sectors["symbol"], sectors["sector"]))

    log(f"prices for {len(members)} members + {BENCHMARK} ...")
    raw = fetch_prices(members + [BENCHMARK], start)
    bars = adjust(raw)
    bars["sector"] = bars["symbol"].map(sector_of)
    bars, res = clean.run(bars, clean.BAR_CHECKS + [clean.make_reused_ticker(mem)])
    checks["bars"] = [r.as_dict() for r in res]
    priced = set(bars["symbol"])
    no_prices = [s for s in members if s not in priced]
    if BENCHMARK not in priced:
        errors.append(f"no prices for the benchmark {BENCHMARK}")

    fund = pd.DataFrame(columns=edgar.COLUMNS)
    if fundamentals:
        log("CIKs ...")
        ciks = {s: int(c) for s, c in zip(sectors["symbol"], sectors["cik"]) if pd.notna(c)}
        try:
            for s, c in fetch_ciks().items():
                ciks.setdefault(s, c)
        except sources.SourceError as exc:
            raise sources.SourceError(f"fundamentals need SEC access: {exc}") from None
        by_cik: dict[int, list[str]] = {}
        for s in sorted(priced - {BENCHMARK}):
            if s in ciks:
                by_cik.setdefault(ciks[s], []).append(s)
        log(f"EDGAR company facts for {len(by_cik)} companies ...")
        parts = [_facts_rows(c, syms, fetch_facts, errors, sync_dir) for c, syms in by_cik.items()]
        parts = [p for p in parts if len(p)]
        if parts:
            fund = pd.concat(parts, ignore_index=True)
        fund, res = clean.run(fund, clean.FUND_CHECKS) if len(fund) else (fund, [])
        checks["fundamentals"] = [r.as_dict() for r in res]

    log("writing ...")
    manifest = _publish(panel, bars, fund, mem, start)
    manifest.update({
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "index": INDEX, "benchmark": BENCHMARK, "limit": limit,
        "sources": {"membership": sources.INTERVALS_URL, "sectors": sources.WIKI_URL, "prices": "yfinance",
                    "fundamentals": "SEC EDGAR company facts" if fundamentals else "skipped"},
        "counts": {
            "members": len(members), "member_periods": len(mem), "members_without_prices": len(no_prices),
            "symbols_with_prices": len(priced), "bar_rows": len(bars),
            "first_date": f"{bars['date'].min():%Y-%m-%d}" if len(bars) else None,
            "last_date": f"{bars['date'].max():%Y-%m-%d}" if len(bars) else None,
            "symbols_without_sector": int(bars.loc[bars["symbol"] != BENCHMARK].groupby("symbol")["sector"].first().isna().sum()),
            "fundamental_rows": len(fund), "symbols_with_fundamentals": int(fund["symbol"].nunique()) if len(fund) else 0,
            "fields": {f: int(n) for f, n in fund.groupby("field")["symbol"].nunique().items()} if len(fund) else {},
        },
        "members_without_prices_examples": no_prices[:20],
        "checks": checks, "errors": errors, "survivorship": SURVIVORSHIP,
        "datasets": DATASETS, "qlib": QLIB_NAME,
    })
    # what SOPHIE's dataset status reads (datasets.read_status): ok, a one-line summary, when
    c = manifest["counts"]
    manifest.update({"ok": not errors, "synced_at": manifest["built_at"],
                     "summary": f"{c['symbols_with_prices']} symbols {c['first_date']} to {c['last_date']}, "
                                f"{c['members_without_prices']} members without prices (survivors only), "
                                f"fundamentals for {c['symbols_with_fundamentals']} symbols"
                                + (f"; TRIAL of {limit} members" if limit else "")
                                + (f"; {len(errors)} errors" if errors else "")})
    sync_dir.mkdir(parents=True, exist_ok=True)
    tmp = sync_dir / "manifest.json.tmp"
    tmp.write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    tmp.replace(sync_dir / MANIFEST.name)
    return manifest


def _publish(panel: Path, bars: pd.DataFrame, fund: pd.DataFrame, mem: pd.DataFrame, start: str) -> dict:
    """Write everything to <panel>.tmp, hash it, then swap it in; a failure leaves the old panel untouched."""
    tmp = panel.with_name(panel.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    bars = bars.sort_values(["date", "symbol"])
    for year, g in bars.groupby(bars["date"].dt.year):
        out = tmp / "bars" / f"year={year}" / "data.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        g[["date", "symbol", "open", "high", "low", "close", "volume", "factor", "sector"]].to_parquet(
            out, index=False, compression="zstd")
    (tmp / "fundamentals").mkdir(parents=True, exist_ok=True)
    fund.sort_values(["symbol", "field", "available"]).to_parquet(tmp / "fundamentals" / "fundamentals.parquet",
                                                                  index=False, compression="zstd")
    (tmp / "membership").mkdir(parents=True, exist_ok=True)
    mem.sort_values(["symbol", "start"]).to_parquet(tmp / "membership" / "membership.parquet", index=False)
    files = {p.relative_to(tmp).as_posix(): _sha(p) for p in sorted(tmp.rglob("*.parquet"))}
    old = panel.with_name(panel.name + ".old")
    shutil.rmtree(old, ignore_errors=True)
    if panel.exists():
        panel.rename(old)
    tmp.rename(panel)
    shutil.rmtree(old, ignore_errors=True)
    digest = hashlib.sha256("".join(f"{k}={v}\n" for k, v in files.items()).encode()).hexdigest()
    return {"panel": str(panel), "start": start, "files": files, "hash": digest[:16]}


def register_with_sophie() -> list[str]:
    """Register (or refresh) the panel's three datasets in SOPHIE's quant registry; returns their names."""
    from sophie_code.config import Settings
    from sophie_code.quant import datasets
    from sophie_code.quant.home import QuantHome

    home = QuantHome.from_settings(Settings())
    m = last_status() or {}
    span = f"{m.get('counts', {}).get('first_date')} to {m.get('counts', {}).get('last_date')}"
    about = {
        "bars": f"S&P 500 members since {START} + SPY, daily, {span}: OHLC adjusted for splits and dividends, "
                "factor = adjusted / raw price (1.0 on recent days, below 1 before later dividends), volume in "
                "adjusted shares, today's GICS sector (none for former members); survivors only",
        "fundamentals": "S&P 500 point in time from SEC EDGAR: equity, assets, shares, annual net income, revenue, "
                        "gross profit, CFO; available = filed + 1 day",
        "membership": f"S&P 500 membership periods (fja05680/sp500) from {START}",
    }
    folders = {"bars": PANEL / "bars", "fundamentals": PANEL / "fundamentals", "membership": PANEL / "membership"}
    for role, name in DATASETS.items():
        datasets.add(home, name, str(folders[role]), role, description=about[role], status=str(MANIFEST))
    return list(DATASETS.values())


def last_status(sync_dir: Path = SYNC_DIR) -> dict | None:
    try:
        return json.loads((Path(sync_dir) / MANIFEST.name).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def format_status(m: dict | None) -> str:
    """The panel in a few lines: what it holds, what cleaning did, what is missing."""
    if not m:
        return "The equity panel has not been built yet (data/equity_panel)."
    c = m.get("counts", {})
    lines = [f"Equity panel ({m.get('index')}), built {m.get('built_at')}, hash {m.get('hash')}"
             + (f", TRIAL limited to {m['limit']} members" if m.get("limit") else "") + ":",
             f"- prices: {c.get('symbols_with_prices')} symbols, {c.get('bar_rows'):,} rows, {c.get('first_date')} to {c.get('last_date')}",
             f"- membership: {c.get('members')} members ({c.get('member_periods')} periods); "
             f"{c.get('members_without_prices')} without prices (delisted: survivors-only data)",
             f"- sectors: {c.get('symbols_without_sector')} symbols without one (former members)",
             f"- fundamentals: {c.get('fundamental_rows'):,} rows for {c.get('symbols_with_fundamentals')} symbols; "
             + ", ".join(f"{k} {v}" for k, v in (c.get("fields") or {}).items())]
    touched = [f"{r['name']} {r['action']} {r['rows']:,}" for part in (m.get("checks") or {}).values()
               for r in part if r.get("rows")]
    if touched:
        lines.append("- cleaning: " + "; ".join(touched))
    if m.get("errors"):
        lines.append(f"- {len(m['errors'])} error(s), first: {m['errors'][0]}")
    lines.append(f"- {m.get('survivorship')}")
    return "\n".join(lines)
