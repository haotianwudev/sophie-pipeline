"""Cleaning checks for the equity panel: each a named function (frame) -> (frame, Result), run in order.

A check either drops rows, repairs values, or only flags; every one reports how many rows it touched and a
few examples, which go into the manifest and the panel's quality report. To add one, write a function and
list it in BAR_CHECKS / FUND_CHECKS / MEMBER_CHECKS.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field

import numpy as np
import pandas as pd


@dataclass
class Result:
    name: str
    action: str  # dropped | repaired | flagged
    rows: int
    about: str
    examples: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def _ex(df: pd.DataFrame, n: int = 5) -> list[str]:
    cols = [c for c in ("symbol", "date", "field", "start") if c in df.columns]
    return [" ".join(str(v)[:10] for v in r) for r in df[cols].head(n).itertuples(index=False)]


# ---- bars ---------------------------------------------------------------------------------------

def bad_price(df):
    bad = df[["open", "high", "low", "close"]].le(0).any(axis=1) | df["close"].isna()
    return df[~bad], Result("bad_price", "dropped", int(bad.sum()), "a price at or below zero, or no close", _ex(df[bad]))


def duplicate_bar(df):
    dup = df.duplicated(["symbol", "date"], keep="last")
    return df[~dup], Result("duplicate_bar", "dropped", int(dup.sum()), "the same symbol and date twice (last kept)", _ex(df[dup]))


def ohlc_inconsistent(df):
    df = df.copy()
    top = df[["open", "close", "low"]].max(axis=1)
    bottom = df[["open", "close", "high"]].min(axis=1)
    bad = (df["high"] < top * 0.999) | (df["low"] > bottom * 1.001)
    df.loc[bad, "high"] = np.maximum(df.loc[bad, "high"], top[bad])
    df.loc[bad, "low"] = np.minimum(df.loc[bad, "low"], bottom[bad])
    return df, Result("ohlc_inconsistent", "repaired", int(bad.sum()), "high below open/close or low above them: set to the range", _ex(df[bad]))


def spike_reversal(df, up: float = 1.0, down: float = -0.5, back: float = 0.8):
    """A one-day jump (over +100% or under -50%) that the next day takes at least 80% back: a bad print."""
    df = df.sort_values(["symbol", "date"]).copy()
    r = df.groupby("symbol")["close"].pct_change()
    nxt = df.groupby("symbol")["close"].shift(-1) / df["close"] - 1
    move = np.log1p(r)
    undo = np.log1p(nxt)
    bad = ((r > up) | (r < down)) & (np.sign(move) != np.sign(undo)) & (undo.abs() >= back * move.abs())
    return df[~bad.fillna(False)], Result("spike_reversal", "dropped", int(bad.fillna(False).sum()),
                                         "a one-day spike reversed the next day (bad print)", _ex(df[bad.fillna(False)]))


def stale_price(df, days: int = 5):
    """The same close for `days` or more days in a row with no volume: the price was not trading."""
    df = df.sort_values(["symbol", "date"]).copy()
    same = df.groupby("symbol")["close"].diff().eq(0) & df["volume"].fillna(0).eq(0)
    run_id = (~same).groupby(df["symbol"]).cumsum()
    run_len = same.groupby([df["symbol"], run_id]).transform("sum")
    bad = same & (run_len >= days)
    return df[~bad], Result("stale_price", "dropped", int(bad.sum()), f"unchanged close with no volume for {days}+ days", _ex(df[bad]))


def factor_jump(df, limit: float = 0.5):
    """The adjustment factor moving more than 50% in a day: usually a split the source adjusted badly."""
    df = df.sort_values(["symbol", "date"])
    ch = df.groupby("symbol")["factor"].pct_change().abs()
    bad = ch > limit
    return df, Result("factor_jump", "flagged", int(bad.sum()), "adjustment factor jumped over 50% in a day", _ex(df[bad]))


def zero_volume(df):
    bad = df["volume"].fillna(0).eq(0)
    return df, Result("zero_volume", "flagged", int(bad.sum()), "days with no volume (kept; the filter layer excludes illiquid days)", _ex(df[bad]))


BAR_CHECKS = [bad_price, duplicate_bar, ohlc_inconsistent, spike_reversal, stale_price, factor_jump, zero_volume]


def make_reused_ticker(mem: pd.DataFrame):
    """A former member whose prices only start after its last membership ended: the ticker now belongs to
    another company (Compuware's CPWR, CSRA), so those prices are not the member's. All its bars go."""
    last_end = mem.groupby("symbol")["end"].max()
    current = set(mem.loc[mem["end"].isna(), "symbol"])

    def reused_ticker(df):
        first = df.groupby("symbol")["date"].min()
        gone = [s for s, d in first.items() if s in last_end.index and s not in current and d > last_end[s]]
        bad = df["symbol"].isin(gone)
        return df[~bad], Result("reused_ticker", "dropped", int(bad.sum()),
                                f"{len(gone)} former members whose prices start after they left the index "
                                "(the ticker was reused)", sorted(gone)[:5])
    return reused_ticker


# ---- fundamentals -------------------------------------------------------------------------------

def nonpositive_size(df):
    bad = df["field"].isin(["assets", "shares"]) & df["value"].le(0)
    return df[~bad], Result("nonpositive_size", "dropped", int(bad.sum()), "assets or shares at or below zero", _ex(df[bad]))


def shares_outlier(df, factor: float = 20.0):
    """Shares jumping more than 20x between filings: usually a units error (thousands vs units)."""
    s = df[df["field"] == "shares"].sort_values(["symbol", "available"])
    ratio = s.groupby("symbol")["value"].pct_change().add(1)
    bad_idx = s.index[(ratio > factor) | (ratio < 1 / factor)]
    bad = df.index.isin(bad_idx)
    return df[~bad], Result("shares_outlier", "dropped", int(bad.sum()), "shares changed more than 20x between filings (units error)", _ex(df[bad]))


FUND_CHECKS = [nonpositive_size, shares_outlier]


# ---- membership ---------------------------------------------------------------------------------

def bad_interval(df):
    bad = df["end"].notna() & (df["end"] < df["start"])
    return df[~bad], Result("bad_interval", "dropped", int(bad.sum()), "membership ending before it starts", _ex(df[bad]))


def make_before_panel(start: str):
    def before_panel(df):
        s = pd.Timestamp(start)
        gone = df["end"].notna() & (df["end"] < s)
        df = df[~gone].copy()
        clipped = df["start"] < s
        df.loc[clipped, "start"] = s
        return df, Result("before_panel", "dropped", int(gone.sum()),
                          f"membership that ended before {start} (and {int(clipped.sum())} starts clipped to it)", [])
    return before_panel


def run(df: pd.DataFrame, checks) -> tuple[pd.DataFrame, list[Result]]:
    results = []
    for check in checks:
        df, res = check(df)
        results.append(res)
    return df.reset_index(drop=True), results
