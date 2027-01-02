# China data (Medallion ETL)

A-share and Hong Kong data for research and live paper records. Code: `src/tools/china_data.py`, `src/tools/china_silver.py`, `src/tools/china_factors.py`, `src/tools/etl_manifest.py`; CLI: `china-data/run.py`; registry: `jobs.toml`; tests: `test/test_china_data.py`, `test/test_china_factors.py`, `test/test_etl_silver.py`. Files live under `SOPHIE_QUANT_DATA` (default `D:/sophie-data`).

## Naming convention: `<layer>-<market>-<name>`

- **`bronze-cn-*`** — raw external ingestion (immutable per-day/quarter files + Bronze `_ready/<dataset>/<asof>.json` manifest).
- **`silver-cn-*`** — zero-network conformed, validated serving tables (atomic swap + fail-closed DQ gates + Silver `_ready/` manifests).
- **`strat-cn-*`** — Gold strategy / paper-record jobs (on the job desk `jobs.json`; read Silver only, verify `_ready/` manifests, zero downloads).
- **`seed-cn-*`** — unscheduled one-time backfill jobs (on the job desk; never placed in `after`).
- **`legacy-cn-*`** — deprecated akshare / Eastmoney / GitHub feeds kept only for historical base files and non-Tushare leftovers (`state-holders`). Do not schedule duplicated Tushare feeds. Still scheduled weekly (Sat) because a live job reads them and nothing replaces them yet: `legacy-cn-hk` (the A/H pair list read by `silver-cn-market`'s HK merge, and HK dividends read by `strat-cn-ah-gap`) and `legacy-cn-reports` (`cn_statements`, read by `strat-cn-zoo`). Retire each one only after its readers move to Tushare.

Old CLI names (`china-tushare`, `china-tushare-factors`, `china-tushare-hk`, `china-fx`, `china-silver`, `china-factors`, `china-market`, `china-hk`, `china-flows`, `china-reports`, `china-fresh`) continue to resolve via `LEGACY_ALIASES` in `src/tools/china_data.py` so in-flight backfills keep running without interruption.

## Jobs

| Job | Layer | Holds | Folder | Source |
|---|---|---|---|---|
| `bronze-cn-tushare` *(default)* | Bronze | listed + delisted stock master, reference (`trade_cal`, `index_daily`/`index_weight` for **CSI 300, 500, 1000**, `sw_members`, `namechange`), `daily_basic`, `stk_limit`, `daily` + `adj_factor`, `moneyflow`, `margin_detail`, `sw_daily` + `index_dailybasic` | `cn_tushare` | XunXiaoTong (15k-pt Tushare relay) |
| `bronze-cn-tushare-ext` | Bronze | quarterly VIP statements (`income/balancesheet/cashflow/fina_indicator/forecast_vip` with silent **6,400-row cap** pagination + self-heal), `report_rc`, `share_float`, `cb_basic`/`cb_daily`, `top_list`, `cyq_perf`, on-demand `stk_factor_pro`/`stk_nineturn` | `cn_tushare` | XunXiaoTong (15k-pt Tushare relay) |
| `bronze-cn-hk` | Bronze | HKEX trading calendar + incremental `hk_daily` (1 call/day covers ~2,021 HK stocks). The relay says "1 call/min" but refused repeat calls 62-240 s apart and took calls ~17 min apart (2027-01-01), so the desk job runs every trading day (one call) with 12-hour retries, and a 40203 stops the step at once; on 2027-01-01 three calls worked, then every call for hours was refused, so the cap may be a count per day | `cn_tushare/hk_daily` | XunXiaoTong Tushare |
| `bronze-cn-fx` | Bronze | SAFE yuan central parity FX rates (the **one** feed Tushare lacks) | `cn_paper/fx.parquet` | akshare `fx_central_parity_safe` |
| `silver-cn-market` | Silver *(no net)* | validates `cn-daily`, builds `cn_paper/qlib` + `release.json` atomically, maps SW2021 `sw_members` → `cn_paper/sectors.parquet` (31/31 L1), merges `cn_flows/h_price` + `hk_daily` → `cn_paper/h_price`, extracts immutable `cn_paper/values/<YYYYMMDD>.parquet` | `cn_paper`, `_ready/` | Bronze files only |
| `silver-cn-factors` | Silver *(no net)* | factor zoo v1 (`26` factors, `7` families, `All`, trouble screen) for CSI 300+500 month ends; per-statement first-published dates (`np.maximum`, no `fmin` look-ahead), `total_mv > 0` guard, emits `_ready/cn-factors/` | `cn_factors/zoo_v1_ts`, `_ready/` | Bronze `cn_tushare` only |
| `legacy-cn-market` | Legacy | historical akshare rates, sectors, owners, margin, northbound, new accounts, market P/E | `cn_flows`, `cn_sectors`, `cn_investors` | akshare |
| `legacy-cn-hk` | Legacy | historical `ah_pairs`, `ah_match.parquet`, `h_price` base, `h_dividend` | `cn_flows` | akshare |
| `legacy-cn-flows` | Legacy | shareholder counts, profit warnings, early results, weekly fund shares, `state-holders` (no bulk Tushare endpoint) | `cn_flows` | akshare, Eastmoney |
| `legacy-cn-reports` | Legacy | duplicated Eastmoney reports/dates/audit/dividends (replaced by `bronze-cn-tushare-ext`) | `cn_statements`, `cn_flows` | Eastmoney |
| `legacy-cn-fresh` | Legacy | old monolithic GitHub `chenditc` + akshare `cn_paper` refresh (replaced by `bronze-cn-*` → `silver-cn-market`) | `cn_paper` | GitHub release, akshare |

```bash
uv run python china-data/run.py --list
uv run python china-data/run.py bronze-cn-tushare --step daily-basic --newest 30
uv run python china-data/run.py bronze-cn-tushare-ext --step vip-statements   # also heals 6,400-row truncated cashflow_vip files
uv run python china-data/run.py bronze-cn-hk --asof 2026-12-31
uv run python china-data/run.py bronze-cn-fx --asof 2026-12-31
uv run python china-data/run.py silver-cn-market --asof 2026-12-31
uv run python china-data/run.py silver-cn-factors --asof 2026-12-31
```

## Readiness contract (`_ready/`)

Every layer atomically writes `<SOPHIE_QUANT_DATA>/_ready/<dataset>/<YYYY-MM-DD>.json` as its **last** step (only after every DQ check passes; fail closed):
- `cn-daily` (Bronze): `daily`, `adj_factor`, `daily_basic` (`>= 5,000` rows, no duplicate `ts_code`).
- `cn-hk-daily` (Bronze): `hk_daily` (`>= 1,000` rows, no dupes, exact date).
- `cn-fx` (Bronze): `cn_paper/fx.parquet` (`>= 1,000` rows, positive HKD parity, fresh within 5 days of `asof`).
- `cn-qlib` (Silver): no missing trading days, no dupes, positive closes, exact index member counts (`300`/`500`/`1000`), atomic swap with rollback.
- `cn-sectors` (Silver): all SW2021 L1 codes mapped (31/31), active CSI 300+500 members covered.
- `cn-hk` (Silver): `>= 95%` of active (non-`LEFT_HK`) pairs reach the latest HKEX trading day `<= asof`.
- `cn-values` (Silver): immutable snapshot (`>= 5,000` rows, no dupes, positive close).
- `cn-factors` (Silver): all 26 factors present, `All` coverage `>= 80%` of safe members.

Strategy scripts (`monthly.py`, `lottery_record.py`, `sct_record.py`) verify upstream `_ready/` manifests via `src/tools/etl_manifest.py:require_ready()` before running, so even manual runs fail fast on stale or incomplete data.

## Bugs fixed (2027-01-01)

1. **`cashflow_vip` silent 6,400-row cap:** 24 quarters (`2018Q4..2026Q2`) were silently truncated at `6,400` rows because `ts_all()` only paginated round multiples of `1,000` (`6400 % 1000 != 0`). Fixed with `PAGE_CAPS = {"cashflow_vip": 6400}` + automatic self-heal in `tushare_vip_statements()` (archives truncated copies to `cn_superseded/`).
2. **`china_factors.py` `np.fmin` look-ahead:** `np.fmin.reduce` across `income_vip`, `balancesheet_vip`, and `cashflow_vip` ignored `NaT` and used the *earliest* statement date (up to 2,282 days spread in 2015, 2,050 in 2020, 231 in 2025). Replaced with per-statement publish dates (`pub_inc`, `pub_bal`, `pub_cfl`) and `np.maximum` (propagates `NaT` when any required table is missing/unpublished).
3. **`total_mv <= 0` guard:** `profit_yield` and `cash_yield` now mask `total_mv > 0` before dividing (no `inf`).
4. **CSI 1000 missing from `INDEXES`:** added `000852.SH` (from `2014`) to `tushare_reference()`.
5. **`report_type` parsing:** normalized via `str.split(".").str[0] == "1"` so string/int/float `'1'`/`1`/`1.0` match identically.

## Backfill vs periodic updates

- **Seed (`china-data/backfill.py`):** unscheduled, resumable chunked download (never placed in `after`). Yields automatically to scheduled desk jobs via `wait_for_desk()` and shares the cross-process relay guard (`src/tools/relay_guard.py`, `<= 18 req/min` total across all processes).
- **Run on T+1b (the user's call, 2027-01-01):** every XSHG desk job has `offset: 1`: the as-of day `{date}` is T, the run is on the next Shanghai trading day at the same clock time (month end → the first trading day of the next month), because the upstream feeds are often late on T itself.
- **Alerts:** every scheduled job and its followers have `due_by = "+1440"`: a failed or missed day alerts only when it is still not done 24 hours after it was due.
- **Retries:** every desk job that retries waits at least 12 hours between tries (the user's call, 2027-01-01: a refusing relay or a late publication is better asked again much later); the `strat-cn-*` records keep their 24 hours.
- **Periodic:** scheduled `bronze-cn-*` jobs run the exact same idempotent writers with `--newest 10` (or `CN_TUSHARE_HK_START`), followed by zero-network `silver-cn-*`, followed by `strat-cn-*` (same `asof`). The daily `bronze-cn-tushare-prices` / `-basic` jobs pass `--asof {date}`: Tushare answers a day it has not published yet with no rows, so without it the step would exit 0 and the desk would record the day as done; with it the step exits 1 until that day's file is saved, and the desk retries (`_need_asof`).

## Rules

- **A saved Bronze file is never asked for again** (except automatic healing of known truncated `PAGE_CAPS` files, archiving the old copy to `cn_superseded/`).
- **Research and serving stay apart;** `cn_flows/h_price` stays immutable when `silver-cn-market` merges `hk_daily` into `cn_paper/h_price`.
- **One China job at a time** under `data/china_data/running.lock`. A killed run leaves the lock; delete it once no China job runs.
- **No direct downloads in strategy jobs.** Strategy jobs consume Silver files and verify `_ready/` manifests only.
- **baostock is retired** (blocked 2026-12-27).
