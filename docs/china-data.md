# China data

Free A-share and Hong Kong data for research. Code: `src/tools/china_data.py`; command line: `china-data/run.py`;
jobs: the `china-*` entries of `jobs.toml`; tests: `test/test_china_data.py`. Files go to `SOPHIE_QUANT_DATA`
(default `D:/sophie-data`).

## The jobs, in the order to run them on an empty disk

| Job | Holds | Folder | Source | A run |
|---|---|---|---|---|
| `china-tushare` *(default)* | listed + delisted stock master, daily valuations/turnover (`daily_basic`), limit-up/down (`stk_limit`), OHLCV + `adj_factor`, order-size `moneyflow`, `margin_detail`, `sw_daily` + `index_dailybasic` | `cn_tushare` | XunXiaoTong (15k-pt Tushare relay, key in `SOPHIE_HOME/.env`) | replaces master, adds missing days |
| `china-tushare-factors` | quarterly VIP statements (`income/balance/cashflow/fina_indicator/forecast_vip`), broker forecasts (`report_rc`), lock-up expiries (`share_float`), convertible bonds (`cb_basic/cb_daily`), `top_list`, Tushare's pre-built chart signals (`stk_factor_pro` back-adjusted columns, `cyq_perf` cost distribution, `stk_nineturn` TD nine-count) | `cn_tushare` | XunXiaoTong (15k-pt Tushare relay) | replaces `cb_basic`, adds missing quarters/days |
| `china-factors` | the factor zoo's set version 1 from the Tushare files (26 factors, 7 family scores, the equal-weight mix `All`, `member`, `safe`, `st`, `sector`) for CSI 300+500 members at every month end since 2005 (`CN_FACTORS_START` narrows it) | `cn_factors/zoo_v1_ts` (`values.parquet`, `meta.json`) | the files of the two jobs above; asks no site | replaces |
| `china-market` | yuan rates, Shenwan sectors, controlling owners, margin, northbound flows, new accounts, market P/E | `cn_flows/fx.parquet`, `cn_sectors`, `cn_investors` | akshare | replaces |
| `china-hk` | companies listed in both markets, their Hong Kong prices and dividends | `cn_flows` | akshare | adds |
| `china-flows` | shareholder counts, profit warnings, early results, weekly fund shares, state shareholders | `cn_flows` | akshare, Eastmoney | adds |
| `china-reports` | income, balance and cash tables, publish dates, audit opinions, dividends, dead companies filled in | `cn_statements`, `cn_flows/a_dividend.parquet` | Eastmoney | adds, then replaces the last three |
| `china-fresh` | the newest prices, Hong Kong prices, rates and sectors | `cn_paper` | GitHub release, akshare | replaces |

```bash
uv run python china-data/run.py --list
uv run python china-data/run.py china-flows --dry-run    # asks no site, writes nothing
uv run python china-data/run.py china-flows
uv run python china-data/run.py china-reports --step audit
uv run python china-data/run.py china-fresh --values 2026-12-31
```

**From SOPHIE**, in any window: ask "update the China flows data", or open `/pipeline`. She sees what each job is for,
can dry-run it, and asks before a real run. **From Claude Code or another folder:**

```bash
uv run --project F:\workspace\sophie-pipeline python F:\workspace\sophie-pipeline\china-data\run.py china-flows
```

Each run writes `data/china_data/<job>.json`
(`ok`, `summary`, `synced_at`).

**XunXiaoTong runs** take the computer's one turn at the relay for each call (`src/tools/relay_guard.py`: other programs and agents,
quant-wiki's `xunxiaotong_client.py` included, wait for it), so together they go at most 18 calls a minute, so a 10-year backfill is about 3 to 4 hours a daily folder. Every
day is its own file, so a stopped run picks up where it stopped. All calls share one kept-alive connection (a new TLS
handshake per call timed out about one call in three, 2026-12-31); connecting may take 15 seconds and an answer 300,
since the relay queues requests (its own advice). A failed connection is tried again after 5, 15, 30, 60 and 120
seconds, then the step stops: never endless retries. A run killed by hand leaves `data/china_data/running.lock`;
delete it once no China job runs. Settings: `CN_TUSHARE_START=YYYYMMDD` (first day, default 20150101),
`CN_TUSHARE_DAYS=N` (only the newest N missing days), `CN_TUSHARE_LIMIT_DAYS=trade` (`stk_limit` only for the first
two trading days after each month end, the days a monthly book trades, about a tenth of the calls; a later run
without it fills in the rest), `CN_TUSHARE_VIP_START` (quarterly statements). `CN_FACTORS_START=YYYY-MM-DD` (first month
end `china-factors` reports; default 2005-01-01, but `daily_basic` holds only from 2015-01-05, so a 2005 start leaves
the value, turnover and size factors empty for ten years and 2015-01-01 reports them in full).
An answer with a round number of rows (1,000 or more) is followed by the next page (`ts_all`): Tushare stops at its cap
for one call without saying so (`balancesheet_vip` gave 7,000 of a quarter's 8,651 rows, 2026-12-31).

**`china-tushare --step reference`** (about 60 calls, replaces): the SSE calendar to the end of the year, CSI 300 and
500 closes, their members month by month (`index_weight`), Shenwan 2021 membership with its dates (`sw_members`) and
every company name with its dates (`namechange`, for ST). `china-factors` needs them.

**The long backfill** (`china-data/backfill.py`, log `data/china_data/backfill.log`): the steps above in chunks, from
2005 for prices, valuations and sectors and from 2004 for the statements. Each chunk is an ordinary `run.py --step`
under the lock; it stays out of the way of the job desk's China jobs (running, trying again within the chunk and
an hour, or about to start: read from the desk's jobs.sqlite); a stop is tried once more after 30 minutes, a second stop ends it. Start it again any
time: it goes on where it stopped.

**`china-factors`** follows the zoo's definitions (quant-wiki `strategies/china/zoo.py`, `FINAL`, tag
`china-zoo-v1-paper-start`) with three differences: company reports as first published (the first version of each
quarter, from its `f_ann_date`; a late report counts only from that day, never from the legal deadline), profit and cash
yield from the reports over market value (Tushare leaves the P/E of a loss-maker empty), and members, sectors and ST from
Tushare. It does not change the frozen paper record, which keeps its own code.

**What else the relay offers:** `china-data/tushare_probe.py` makes one call to each of 150 Tushare Pro endpoints;
the answer of 2026-12-31 (127 answer, with their columns) is `docs/tushare_probe_2026-12-31.json`, and the summary is in
SOPHIE's wiki, `how-it-works/quant-research`, "Everything the relay offers".

**Tushare's pre-built signals** (`stk-factor-pro`, `cyq-perf`, `stk-nineturn` steps of `china-tushare-factors`): these
are chart indicators, not a factor model — no exposures, no factor returns, no covariance. One call per trading day,
~5,300 days from 2005, measured on 2026-12-31 through the relay:

| Step | Holds | Per day | History | Full |
|---|---|---|---|---|
| `stk-factor-pro` | `stk_factor_pro`, the back-adjusted (`_hfq`) columns only: 74 chart indicators (MACD, KDJ, RSI, Bollinger, CCI, DMI, BIAS, moving averages…) as `close_hfq` etc., plus `downdays/updays/lowdays/topdays` | 84 cols, ~3.4 MB, ~40 s | 2005+ (1,343 stocks on 2005-01-04) | ~32 h, ~9.6 GB (all 261 columns: ~50 s, ~9.8 MB, 53 GB) |
| `cyq-perf` | cost distribution: `cost_5pct`…`cost_95pct`, `weight_avg`, `winner_rate` (share of holders in profit, **in per cent**: 0–100, not 0–1 — 2026-12-31 median 27.5) | 11 cols, 0.13 MB, 3.9 s | **2018-01-02** (2017-12-29 is empty) | ~2.4 h, 0.28 GB |
| `stk-nineturn` | TD nine-count: `up_count`, `down_count`, `nine_up_turn`, `nine_down_turn` | 13 cols, 0.19 MB, 5.2 s | 2005+ | ~7.7 h, 1.0 GB |

`stk_factor_pro` is kept as the back-adjusted columns only: the 26 fields it repeats from `daily`/`daily_basic` are
already on disk, and the other two adjustments (`_bfq`, `_qfq`) are the same indicator on another price scale. The relay
still builds the whole answer, so the columns saved cut disk ~3x, not the ~40 s a call takes. `cyq_perf` starts in 2018
(asked with `since="20180102"`, so the earlier days are never requested). **Its cost distribution is an estimate, not holder
records:** chip distribution ("CYQ") is built from each day's prices and turnover with a decay of older positions; Tushare does
not publish its own method. So it can be rebuilt from our `daily` and `daily_basic` back to 2005, and Tushare's version is a
check on ours; `stk_factor_pro` keeps delisted stocks (190 of
the 347 on 2015-01-05), so it is usable point-in-time.

**Checked on the first downloaded days** (2027-01-01), against our own `daily` and `adj_factor`:

- `close_hfq` is exactly `close × adj_factor` (ratio 1.000000, p99 1.000001) — Tushare's back-adjustment is the same
  scale as ours, so every `_hfq` indicator can be recomputed from our files. `ma_hfq_5` for 600088.SH matched our own
  5-day mean to the digit (41.381), and KDJ 41.056 / 29.741 against 41.054 / 29.732 recomputed; MACD differed in the
  third decimal from my too-short EMA warm-up, not from the data.
- `stk_factor_pro` has the same 5,580 stocks as our `daily` on 2026-12-31 (no stock on one and not the other). Warm-up
  gaps on a single day: `ma_hfq_250` empty for 156 of 5,580 stocks (recent listings), `ma_hfq_5` for 2.
- `cyq_perf` breaks its own bounds rarely: over 3.79 M rows (693 days) `winner_rate` > 100 on **3,167 (0.084 %)** and
  `weight_avg` outside the 5–95 % cost band on **2,375 (0.063 %)**; the cost levels themselves are always ordered
  (`cost_5pct ≤ … ≤ cost_95pct`, 0 violations) and `his_low ≤ his_high` always. The over-100 values run **100.01 to
  100.60** (median 100.06), so clamp them to 100 rather than distrusting the column. `his_high` is below the day's
  `high` for 14 of 5,580 stocks — it is a 100-day history range, not today's.
- On 2026-12-31, `stk_nineturn` flags 79 stocks with a nine-up turn (`nine_up_turn` = `"+9"`) and 606 with a nine-down
  turn (`"-9"`). **These two columns are text, not booleans** (the string `"+9"`/`"-9"` or None), and `freq` is the
  string `"daily"`; cast before using them as a flag.
- `cyq_perf` per-day coverage grows with the market: 5,009 stocks on 2022-11-17 rising to 5,580 on 2026-12-31.

## Scheduled (SOPHIE's job desk, since 2027-01-01)

The Windows tasks `sophie-china-weekly` and `sophie-china-month-end` are disabled (their XML is kept in SOPHIE's
`jobs/windows-tasks-backup`). The desk runs while a SOPHIE window is open (`sophie jobs start` without one); `sophie jobs` or
the viewer's Jobs tab show it.

| Desk job | When | Runs |
|---|---|---|
| `china-weekly` | Saturday 07:00 | `china-data/weekly.cmd`: `china-market`, `china-hk`, `china-flows`, `china-reports`, logged to `data/china_data/weekly.log` |
| `china-month-end` | last Shanghai trading day, 16:30 China time; again once a day until done | the user's month-end script (quant-wiki `strategies/china/lottery_month_end.cmd`): `china-fresh`, `china-fresh --values DATE`, Tushare `daily_basic`, then the paper records; it fails while any record is still due, so the desk tries again |

The desk's own locks do not see this repo's `running.lock`: a China job started by hand while the desk runs one fails
with "another China job is running" and is tried again later.

## Rules

- **A saved file is not asked for again.** To fetch one again, move it away first.
- **A replaced research file is kept** in `cn_superseded/<time>/`, so an earlier result can be repeated.
- **Research and fresh data stay apart.** `china-fresh` writes only `cn_paper`.
- **Matched pairs are never rebuilt** once `cn_flows/ah_match.parquet` exists: they decide what a study reads.
- **Two steps end at a fixed period** (`LAST_REPORT_DATES`, `LAST_HOLDER_YEAR`). Move them on purpose only.
- **One China job at a time.** They share a lock. A refusal by a site stops the job; do not start it again at once.
- **`china-fresh` replaces the price folder.** Do not run it while another program reads `cn_paper`: the lock covers
  only these jobs.
- **Book values are saved within 5 days** of their date (`--values`), because the site later rewrites old dates.

## Not here

- `qlib/cn_qlib`, the research copy of the prices: the jobs read its member lists and calendar.
- Daily valuations from baostock: it blocked us on 2026-12-27 after many calls, so there is no job that calls it.
