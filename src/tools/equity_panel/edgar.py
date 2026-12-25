"""SEC EDGAR company facts -> point-in-time fundamental rows.

A company-facts JSON holds every XBRL value a company ever filed: facts -> taxonomy -> tag -> units -> a list
of {start?, end, val, accn, fy, fp, form, filed}. One filing also repeats older periods (a 10-K shows last
year next to this year), so taking every value as "known on its filing date" would let an old comparative
overwrite the current figure. The rules, applied per field:

1. Only 10-K / 10-Q filings (and their /A amendments).
2. Flow fields (income, revenue, cash flow) use annual values only: a duration of 330 to 400 days. (A POC
   choice: trailing-twelve-month sums from quarters would be fresher; see docs/equity-panel.md.)
   Stock fields (equity, assets, shares) use instant values from any 10-K or 10-Q.
3. Several tags can mean one field (revenue changed tag in 2018): the first tag in FIELDS that has a value
   for a filing and period wins.
4. Per filing, only its own (latest) period is kept: comparatives are history it repeats.
5. Over time, a filing about a period older than one already known is dropped (an amendment of last year's
   10-K must not replace this year's figure); the same period filed again (an amendment) replaces it.
6. `available` = filed + 1 day: the value is usable from the day after it was published.
"""

from __future__ import annotations

import pandas as pd

FORMS = {"10-K", "10-Q", "10-K/A", "10-Q/A", "10-KT", "10-KT/A"}
ANNUAL_FORMS = {"10-K", "10-K/A", "10-KT", "10-KT/A"}
# field -> (kind, [(taxonomy, tag, unit), ...] in priority order)
FIELDS: dict[str, tuple[str, list[tuple[str, str, str]]]] = {
    "equity": ("instant", [("us-gaap", "StockholdersEquity", "USD"),
                           ("us-gaap", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", "USD")]),
    "assets": ("instant", [("us-gaap", "Assets", "USD")]),
    "shares": ("instant", [("dei", "EntityCommonStockSharesOutstanding", "shares"),
                           ("us-gaap", "CommonStockSharesOutstanding", "shares")]),
    "net_income": ("annual", [("us-gaap", "NetIncomeLoss", "USD"),
                              ("us-gaap", "ProfitLoss", "USD")]),
    "revenue": ("annual", [("us-gaap", "Revenues", "USD"),
                           ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax", "USD"),
                           ("us-gaap", "SalesRevenueNet", "USD")]),
    "gross_profit": ("annual", [("us-gaap", "GrossProfit", "USD")]),
    "cfo": ("annual", [("us-gaap", "NetCashProvidedByUsedInOperatingActivities", "USD")]),
}
COLUMNS = ["symbol", "field", "value", "available", "period_end", "form", "filed", "cik"]


def _entries(facts: dict, kind: str, tags: list[tuple[str, str, str]]) -> pd.DataFrame:
    rows = []
    for prio, (tax, tag, unit) in enumerate(tags):
        for e in facts.get("facts", {}).get(tax, {}).get(tag, {}).get("units", {}).get(unit, []):
            form = e.get("form", "")
            if form not in FORMS or e.get("val") is None or not e.get("end") or not e.get("filed"):
                continue
            if kind == "annual":
                if form not in ANNUAL_FORMS or not e.get("start"):
                    continue
                days = (pd.Timestamp(e["end"]) - pd.Timestamp(e["start"])).days
                if not 330 <= days <= 400:
                    continue
            elif e.get("start") and tax != "dei":  # a duration under an instant field: not a balance
                continue
            rows.append({"prio": prio, "value": float(e["val"]), "period_end": e["end"], "form": form,
                         "filed": e["filed"], "accn": e.get("accn", "")})
    return pd.DataFrame(rows)


def facts_to_rows(facts: dict, symbol: str, cik: int | None = None) -> pd.DataFrame:
    """Point-in-time rows (COLUMNS) for one company, following the module's rules."""
    out = []
    for field, (kind, tags) in FIELDS.items():
        df = _entries(facts, kind, tags)
        if df.empty:
            continue
        df["period_end"] = pd.to_datetime(df["period_end"])
        df["filed"] = pd.to_datetime(df["filed"])
        # rule 3: the best tag per filing and period
        df = df.sort_values("prio").drop_duplicates(["accn", "period_end"], keep="first")
        # rule 4: per filing, its own latest period
        df = df[df["period_end"] == df.groupby("accn")["period_end"].transform("max")]
        # rule 5: never step back to an older period
        df = df.sort_values(["filed", "period_end"], kind="stable")
        newest_before = df["period_end"].cummax().shift(1)
        df = df[newest_before.isna() | (df["period_end"] >= newest_before)]
        df = df.drop_duplicates(["filed", "period_end"], keep="last")
        df = df.assign(field=field, symbol=symbol, cik=cik, available=df["filed"] + pd.Timedelta(days=1))
        out.append(df)
    if not out:
        return pd.DataFrame(columns=COLUMNS)
    return pd.concat(out, ignore_index=True)[COLUMNS]
