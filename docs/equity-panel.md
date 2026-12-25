# Equity panel: point-in-time S&P 500 data for factor research

The data layer (layer 1) of SOPHIE's factor long/short plan (`sophie-code/docs/plans/factor-ls.md`, step 2).
A proof of concept: free sources, the simplest working choice at each step, every limit stated.

## What it builds

```
data/equity_panel/                        what SOPHIE reads; nothing else lives here
  bars/year=YYYY/data.parquet             date, symbol, open, high, low, close, volume, factor, sector
  fundamentals/fundamentals.parquet       symbol, field, value, available, period_end, form, filed, cik
  membership/membership.parquet           symbol, start, end, index, company
data/equity_panel_sync/                   bookkeeping (outside the panel: SOPHIE fingerprints the panel)
  manifest.json                           sources, counts, every cleaning check's result, file hashes, hash
  edgar/<cik>.parquet                     extracted EDGAR rows per company, refetched after 7 days
```

Registered in SOPHIE as datasets `sp500_bars` (role bars), `sp500_fund` (fundamentals) and
`sp500_membership` (membership); `quant_setup("build_qlib_data", dataset="sp500_bars",
fundamentals="sp500_fund", membership="sp500_membership", name="sp500_qlib")` turns them into the qlib
folder: market `sp500` (point-in-time members), `$sector`, each fundamental as `$<field>`.

## Sources

| Data | Source | Notes |
|---|---|---|
| Membership | [fja05680/sp500](https://github.com/fja05680/sp500) "S&P 500 Ticker Intervals.csv" (MIT) | ticker, start, end since 1996; clipped to 2005. Wikipedia's page no longer has its changes table |
| Sector | Wikipedia "List of S&P 500 companies" | today's GICS sector, so only today's members have one |
| CIK | SEC `company_tickers.json` | every ticker listed today |
| Prices | yfinance, `auto_adjust=False` | raw OHLC + Adj Close; `factor = adj / raw`, prices x factor, volume / factor (qlib's convention) |
| Fundamentals | SEC EDGAR company facts | needs `SEC_USER_AGENT` (a contact) in `.env`, set by the user |

## Point-in-time rules (fundamentals, `edgar.py`)
1. Only 10-K / 10-Q and their amendments.
2. Flow fields (`net_income`, `revenue`, `gross_profit`, `cfo`) are annual values (330-400 day durations);
   stock fields (`equity`, `assets`, `shares`) are instants from any 10-K or 10-Q.
3. Fallback tags per field in priority order (revenue changed tag in 2018).
4. Per filing, only its own latest period: the comparatives a filing repeats are dropped.
5. A filing about a period older than one already known is dropped (an old amendment never replaces a
   newer figure); the same period filed again replaces it.
6. `available` = filed + 1 day.

## Cleaning (`clean.py`; each check a named function, counts and examples in the manifest)
| Check | Action |
|---|---|
| bad_price | drop rows with a price at or below 0, or no close (today's unfinished session) |
| duplicate_bar | drop repeats of a symbol and date |
| ohlc_inconsistent | repair high / low to cover open and close |
| spike_reversal | drop a one-day move over +100% or under -50% that reverses 80% the next day |
| stale_price | drop 5+ days of an unchanged close with no volume |
| factor_jump | flag an adjustment factor moving over 50% in a day |
| zero_volume | flag days with no volume |
| reused_ticker | drop every bar of a former member whose prices start after it left (the ticker now belongs to another company: CPWR, CSRA) |
| bad_interval, before_panel | membership ending before it starts; periods before 2005 |
| nonpositive_size, shares_outlier | assets or shares at or below 0; shares moving 20x between filings |

## Running it
```
poetry run python equity-panel/run.py --limit 20   # a trial on 20 of today's members
poetry run python equity-panel/run.py              # everything, then registers the datasets with SOPHIE
poetry run python equity-panel/run.py --status
```
SOPHIE: `equity_panel_status` (read-only) and `equity_panel_sync` (asks first) in the Sophie data plugin.
Every run rebuilds the whole panel (adjusted prices change when a dividend is paid, so appending would mix
adjustments): about a minute for prices; the first EDGAR pass a few minutes more, then cached.

## Limits (stated on every result)
- **Survivors only:** yfinance has no delisted stocks. Of 1,043 members since 2005, about 400 have no
  prices; the history is missing the stocks that failed or were acquired, which flatters every backtest,
  short side most.
- Sectors only for today's members; former members that still trade have none.
- Tickers reused by another company are dropped, not mapped to the right company.
- Annual flow fields only (no trailing-twelve-month from quarters); EDGAR tags vary by company.
- The fix for the first limit is a paid source with delisted stocks (Sharadar, Norgate): the plan's §9.
