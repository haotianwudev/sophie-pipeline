"""Every network call of the equity panel, each a small function the sync takes as a parameter (tests pass
fakes). Free sources only (proof of concept):

- membership: fja05680/sp500 on GitHub (MIT), "S&P 500 Ticker Intervals.csv": ticker, company, start, end
- sectors: Wikipedia's "List of S&P 500 companies" (today's members, GICS sector)
- CIKs: SEC's company_tickers.json (every listed ticker -> CIK)
- prices: yfinance (adjusted via Adj Close; has no delisted stocks: survivors only)
- fundamentals: SEC EDGAR company facts (XBRL), one JSON per company

SEC asks every client to name a contact in its User-Agent: SEC_USER_AGENT in .env, set by the user.
"""

from __future__ import annotations

import io
import os
import time

import pandas as pd

from . import norm_symbol

INTERVALS_URL = "https://raw.githubusercontent.com/fja05680/sp500/master/S%26P%20500%20Ticker%20Intervals.csv"
WIKI_URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
GENERIC_UA = "sophie-equity-panel/0.1"
SEC_PAUSE = 0.15  # SEC allows 10 requests a second; stay well under


class SourceError(RuntimeError):
    pass


def _get(url: str, headers: dict | None = None, timeout: int = 60):
    import requests

    r = requests.get(url, headers={"User-Agent": GENERIC_UA, **(headers or {})}, timeout=timeout)
    if r.status_code != 200:
        raise SourceError(f"{url}: HTTP {r.status_code}")
    return r


def sec_headers() -> dict:
    if not os.environ.get("SEC_USER_AGENT"):  # the CLI loads .env; a caller like the SOPHIE plugin may not have
        from dotenv import load_dotenv

        from . import ROOT

        load_dotenv(ROOT / ".env", override=False)
    ua = os.environ.get("SEC_USER_AGENT", "").strip()
    if not ua:
        raise SourceError("SEC_USER_AGENT is not set: SEC EDGAR needs a contact in the User-Agent. Add "
                          'SEC_USER_AGENT="Sophie research <your email>" to sophie-pipeline/.env')
    return {"User-Agent": ua, "Accept-Encoding": "gzip, deflate"}


def fetch_membership() -> pd.DataFrame:
    """symbol, company, start, end (NaT = still a member)."""
    df = pd.read_csv(io.StringIO(_get(INTERVALS_URL).text))
    df = df.rename(columns={"ticker": "symbol", "start_date": "start", "end_date": "end"})
    df["symbol"] = df["symbol"].map(norm_symbol)
    df["start"] = pd.to_datetime(df["start"])
    df["end"] = pd.to_datetime(df["end"])
    return df[["symbol", "company", "start", "end"]]


def fetch_sectors() -> pd.DataFrame:
    """Today's members: symbol, sector (GICS), cik."""
    import bs4

    soup = bs4.BeautifulSoup(_get(WIKI_URL).text, "html.parser")
    table = soup.find("table", id="constituents")
    if table is None:
        raise SourceError("Wikipedia's S&P 500 page has no 'constituents' table any more")
    rows = [[c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])] for tr in table.find_all("tr")]
    head, body = rows[0], [r for r in rows[1:] if len(r) == len(rows[0])]
    df = pd.DataFrame(body, columns=head)
    out = pd.DataFrame({"symbol": df["Symbol"].map(norm_symbol), "sector": df["GICS Sector"]})
    out["cik"] = pd.to_numeric(df.get("CIK"), errors="coerce").astype("Int64")
    return out


def fetch_ciks() -> dict[str, int]:
    """Every ticker SEC knows today -> CIK (also stocks that left the index but still file)."""
    data = _get(SEC_TICKERS_URL, headers=sec_headers()).json()
    return {norm_symbol(v["ticker"]): int(v["cik_str"]) for v in data.values()}


def fetch_companyfacts(cik: int) -> dict:
    time.sleep(SEC_PAUSE)
    return _get(SEC_FACTS_URL.format(cik=int(cik)), headers=sec_headers(), timeout=120).json()


def fetch_prices(symbols: list[str], start: str, batch: int = 80) -> pd.DataFrame:
    """Daily bars from yfinance, long: date, symbol, open, high, low, close, adj_close, volume (raw prices;
    the sync adjusts them). A symbol yfinance does not have (usually delisted) is simply absent."""
    import yfinance as yf

    frames = []
    for i in range(0, len(symbols), batch):
        chunk = symbols[i:i + batch]
        raw = yf.download(chunk, start=start, auto_adjust=False, actions=False, group_by="ticker",
                          threads=True, progress=False)
        if raw is None or raw.empty:
            continue
        if not isinstance(raw.columns, pd.MultiIndex):  # one symbol: plain columns
            raw.columns = pd.MultiIndex.from_product([[chunk[0]], raw.columns])
        for sym in raw.columns.get_level_values(0).unique():
            g = raw[sym].dropna(how="all")
            if g.empty or "Close" not in g:
                continue
            g = g.rename(columns={"Open": "open", "High": "high", "Low": "low", "Close": "close",
                                  "Adj Close": "adj_close", "Volume": "volume"})
            g = g.reset_index().rename(columns={"Date": "date", "index": "date"})
            g["symbol"] = norm_symbol(sym)
            frames.append(g[["date", "symbol", "open", "high", "low", "close", "adj_close", "volume"]])
    if not frames:
        return pd.DataFrame(columns=["date", "symbol", "open", "high", "low", "close", "adj_close", "volume"])
    df = pd.concat(frames, ignore_index=True)
    df["date"] = pd.to_datetime(df["date"]).dt.tz_localize(None).dt.normalize()
    return df
