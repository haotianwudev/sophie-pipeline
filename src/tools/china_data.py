"""Free China A-share and Hong Kong data for research, as Parquet and CSV files under SOPHIE_QUANT_DATA.

Two kinds of data, kept apart on purpose:

- **research data** (`cn_flows`, `cn_statements`, `cn_sectors`, `cn_investors`): what backtests read. Most steps are
  resumable: a file that exists is never asked for again. A step that has to replace a file (a `replace` step) first
  keeps the old one under `cn_superseded/<time>/`, so an earlier result can always be repeated.
- **fresh data** (`cn_paper`): the newest copy, for work on the current month. It never touches the research data.

`JOBS` is the registry: each job (an entry in jobs.toml) is a list of steps in the order they must run. A new download
is one function and one entry. `run_job` runs a job, one step at a time, under one lock for all China jobs, and writes
`data/china_data/<job>.json` in the Dataset.status shape. The command line is `china-data/run.py`; the user's guide is
`docs/china-data.md`.

The sites are free and limit callers: one request at a time, with a pause, and a refusal (an HTTP error) stops the job
at once. baostock is not here: it blocked us on 2026-12-27. XunXiaoTong (Tushare relay, key in SOPHIE_HOME/.env) is the
default China A-share source for daily prices, valuations, limit prices and delisted stocks (`china-tushare`, plus
`fresh_values` when configured).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import pandas as pd

from .relay_guard import RelayBusy, relay_turn

ROOT = Path(__file__).resolve().parents[2]
DATA = Path(os.environ.get("SOPHIE_QUANT_DATA") or "D:/sophie-data")
STATE = ROOT / "data" / "china_data"
UA = {"User-Agent": "Mozilla/5.0"}
EASTMONEY = "https://datacenter-web.eastmoney.com/api/data/v1/get?"
XUNXIAOTONG_URL = "https://xunxiaotong.cn/data"
INDEXES = ("000300.SH", "000905.SH", "000852.SH")  # CSI 300, CSI 500, CSI 1000
INDEX_START = {"000300.SH": 2005, "000905.SH": 2005, "000852.SH": 2014}  # CSI 1000 launched 2014-10
HK_DAILY_PAUSE = 75.0  # Tushare caps hk_daily at "1 call/minute" (error 40203); 62 s was still refused
HK_DAILY_RETRY_WAITS = (90.0, 150.0, 240.0)  # after a 40203: wait this long and ask again
_LAST_HK_DAILY_CALL = 0.0
XUNXIAOTONG_PAUSE = 3.3  # <=18 req/min (standard card cap: 20 req/min)
XUNXIAOTONG_NET_WAITS = (5, 15, 30, 60, 120)  # a failed connection is tried again after these waits, then the step stops (never endlessly)
XUNXIAOTONG_TIMEOUT = (15, 300)  # seconds to connect (a TLS handshake there hangs now and then), and to wait for an answer: the relay queues requests
PRICE_RELEASE = "https://api.github.com/repos/chenditc/investment_data/releases/latest"
NO_DATA = 9201  # Eastmoney's code for "nothing for this question"
LOCK_HOURS = 12  # a lock older than this is left over from a killed run

# Research files end here, so that a study repeated later reads the same periods. Move them on purpose only.
LAST_REPORT_DATES = "2025-09-30"
LAST_HOLDER_YEAR = 2025


class Stop(RuntimeError):
    """The step cannot go on: the site refused or did not answer, or an input is missing. What was saved stays."""


def say(*a) -> None:
    print(*a, flush=True)


# ---- files -------------------------------------------------------------------------------------------------------

def _write(df: pd.DataFrame, path: Path) -> None:
    """To a temporary file first, so that a reader never sees half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    if path.suffix == ".csv":
        df.to_csv(tmp, index=False, encoding="utf-8")
    else:
        df.to_parquet(tmp)
    os.replace(tmp, path)


def save_new(df: pd.DataFrame, path: Path) -> None:
    """Save a file that must not exist yet."""
    if path.exists():
        raise Stop(f"{path} is already saved and stays as it is")
    _write(df, path)


def replace(df: pd.DataFrame, path: Path) -> None:
    """Replace a file; the old one is kept under cn_superseded/<time>/. An empty answer never replaces anything."""
    if df is None or df.empty:
        raise Stop(f"an empty answer for {path.name}: the old file stays")
    if path.exists():
        kept = DATA / "cn_superseded" / f"{datetime.now():%Y%m%d-%H%M%S}" / path.relative_to(DATA)
        kept.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, kept)
    _write(df, path)


def _need(path: Path, job: str) -> Path:
    if not path.exists():
        raise Stop(f"{path} is missing: run the job {job} first")
    return path


# ---- sources -----------------------------------------------------------------------------------------------------

def _open(url: str, timeout: int = 90):
    return urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout)


def _read_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.is_file():
        return out
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def _load_xunxiaotong() -> tuple[str, str]:
    """Load XUNXIAOTONG_BASE_URL and XUNXIAOTONG_KEY from env, SOPHIE_HOME/.env, or repo .env."""
    url = os.environ.get("XUNXIAOTONG_BASE_URL", "").strip()
    key = os.environ.get("XUNXIAOTONG_KEY", "").strip()
    if not url or not key:
        sophie_home = Path(os.environ.get("SOPHIE_HOME") or (Path.home() / "sophie-code-cache"))
        for candidate in (sophie_home / ".env", ROOT / ".env"):
            vals = _read_env_file(candidate)
            url = url or vals.get("XUNXIAOTONG_BASE_URL", "")
            key = key or vals.get("XUNXIAOTONG_KEY", "")
            if url and key:
                break
    return (url or XUNXIAOTONG_URL).rstrip("/"), key


_RELAY = None  # one kept-alive connection to the relay: a new TLS handshake for every call timed out about one call in three


def _relay_post(url: str, body: dict, headers: dict[str, str], timeout=XUNXIAOTONG_TIMEOUT) -> tuple[int, dict[str, str], bytes]:
    """POST to the relay over one reused session; a broken connection raises OSError like urllib does."""
    global _RELAY
    import requests

    if _RELAY is None:
        _RELAY = requests.Session()
    try:
        r = _RELAY.post(url, data=json.dumps(body).encode("utf-8"), headers={"Content-Type": "application/json", **UA, **headers}, timeout=timeout)
    except requests.RequestException as e:
        _RELAY = None  # start a fresh connection next time
        raise OSError(f"{type(e).__name__}") from None
    return r.status_code, dict(r.headers.items()), r.content


def _post_json(url: str, body: dict, headers: dict[str, str], timeout: int = 60) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json", **UA, **headers},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers.items()), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers.items()), e.read()


_LAST_TS_CALL = 0.0


def ts(api_name: str, fields: str = "", pause: float = XUNXIAOTONG_PAUSE, timeout=XUNXIAOTONG_TIMEOUT, **params) -> pd.DataFrame:
    """Query the XunXiaoTong Tushare-compatible relay (default China A-share data source).

    One call at a time on this computer and `pause` after anyone's last (relay_guard.relay_turn: other programs and agents
    wait their turn), so the 20 req/min standard-card limit holds for all; honors 429 Retry-After (max 3 retries), retries a dropped
    connection with the waits of XUNXIAOTONG_NET_WAITS, and stops cleanly on 401/502/503 or Tushare API errors
    without exposing the key.
    """
    global _LAST_TS_CALL
    base_url, key = _load_xunxiaotong()
    if not key:
        raise Stop("XUNXIAOTONG_KEY is missing (set it in SOPHIE_HOME/.env)")
    attempt, net = 0, 0
    while True:
        try:
            with relay_turn(pause):   # one call at a time on this computer, `pause` after anyone's last (relay_guard.py)
                _LAST_TS_CALL = time.monotonic()
                code, hdrs, raw = _relay_post(
                    f"{base_url}/api",
                    {"api_name": api_name, "params": params, "fields": fields},
                    {"Authorization": f"Bearer {key}"},
                    timeout=timeout,
                )
        except RelayBusy as e:
            raise Stop(str(e)) from None
        except OSError as e:
            if net >= len(XUNXIAOTONG_NET_WAITS):
                raise Stop(f"XunXiaoTong {api_name} network error {net + 1} times in a row: {type(e).__name__}") from None
            time.sleep(XUNXIAOTONG_NET_WAITS[net])
            net += 1
            continue
        if code == 429:
            if attempt >= 3:
                raise Stop(f"XunXiaoTong {api_name} rate-limited (429) after 3 retries")
            attempt += 1
            retry_after = next((v for k, v in hdrs.items() if k.lower() == "retry-after"), "")
            try:
                wait_s = max(float(retry_after), pause)
            except ValueError:
                wait_s = max(10.0, pause * 2)
            time.sleep(min(wait_s, 120.0))
            continue
        if code == 401:
            raise Stop(f"XunXiaoTong {api_name} returned 401: key invalid or expired")
        if code in (502, 503):
            raise Stop(f"XunXiaoTong {api_name} returned HTTP {code} upstream error")
        if code >= 400:
            raise Stop(f"XunXiaoTong {api_name} failed with HTTP {code}")
        payload = json.loads(raw.decode("utf-8"))
        if payload.get("code") != 0:
            raise Stop(f"XunXiaoTong {api_name} error {payload.get('code')}: {payload.get('msg')}")
        data = payload.get("data") or {}
        return pd.DataFrame(data.get("items") or [], columns=data.get("fields") or [])


def eastmoney_page(report: str, columns: str, where: str, sort: str, page: int = 1, pause: float = 2) -> dict | None:
    """One page of an Eastmoney data centre table; None when it has nothing for this question. An HTTP error is a
    refusal and stops at once; a broken connection is tried three times."""
    q = dict(reportName=report, columns=columns, filter=where, pageSize=500, pageNumber=page, sortColumns=sort,
             sortTypes=",".join("1" for _ in sort.split(",")))
    for k in range(3):
        try:
            with _open(EASTMONEY + urllib.parse.urlencode(q), 60) as r:
                d = json.load(r)
        except urllib.error.HTTPError as e:
            raise Stop(f"Eastmoney refused {report} with {e.code}: do not run again at once") from None
        except (OSError, ValueError) as e:
            say(f"retry {report} page {page}: {type(e).__name__} {str(e)[:80]}")
            time.sleep(20 * (k + 1))
            continue
        time.sleep(pause)
        if d.get("result"):
            return d["result"]
        if d.get("code") == NO_DATA:
            return None
        raise Stop(f"Eastmoney gave no answer for {report}: {d.get('code')} {d.get('message')}")
    raise Stop(f"Eastmoney: 3 connection errors in a row for {report}")


def eastmoney(report: str, columns: str, where: str, sort: str, pause: float = 2) -> pd.DataFrame:
    """Every page of a table. The number of rows must be what the site says it has."""
    first = eastmoney_page(report, columns, where, sort, 1, pause)
    if first is None:
        return pd.DataFrame(columns=columns.split(","))
    rows = list(first["data"])
    for n in range(2, first["pages"] + 1):
        rows += (eastmoney_page(report, columns, where, sort, n, pause) or {"data": []})["data"]
    if len(rows) != first["count"]:
        raise Stop(f"{report}: {len(rows)} rows of {first['count']}; nothing saved")
    return pd.DataFrame(rows)


def by_codes(report: str, columns: str, key: str, codes: list[str], sort: str, extra: str = "", batch: int = 40,
             pause: float = .5) -> pd.DataFrame:
    """A table for many companies, some at a time."""
    parts = []
    for i in range(0, len(codes), batch):
        some = ",".join(f'"{c}"' for c in codes[i:i + batch])
        x = eastmoney(report, columns, f"({key} in ({some})){extra}", sort, pause)
        if len(x):
            parts.append(x)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=columns.split(","))


def ak(name: str, **kw) -> pd.DataFrame:
    """An akshare call. akshare renames functions; its error text gives the new name. A slow site is tried 4 times."""
    import akshare

    slow = 0
    for _ in range(8):
        try:
            return getattr(akshare, name)(**kw)
        except AttributeError as e:
            m = re.search(r"请改用 ak\.(\w+)", str(e))
            if not m:
                raise
            name = m.group(1)
        except OSError as e:
            slow += 1
            if slow >= 4:
                raise
            say("slow site, again:", name, type(e).__name__)
            time.sleep(15)
    raise Stop(f"akshare: {name} did not answer")


def _text(df: pd.DataFrame) -> pd.DataFrame:
    """Mixed columns as text, so that Parquet takes them; missing stays missing."""
    df = df.copy()
    for c in df.columns[df.dtypes == object]:
        df[c] = df[c].map(lambda v: None if v is None or v != v else str(v))
    return df


# ---- names -------------------------------------------------------------------------------------------------------

def members() -> list[str]:
    """Every stock that was ever in the CSI 300 or 500 and has a price file, dead companies included: SH600000."""
    q = DATA / "qlib" / "cn_qlib"
    names = {s for n in ("csi300", "csi500")
             for s in pd.read_csv(_need(q / "instruments" / f"{n}.txt", "that builds cn_qlib"), sep="\t", header=None)[0]}
    return sorted(s for s in names if (q / "features" / s.lower() / "close.day.bin").exists())


def secucode(s: str) -> str:
    """SH600000 -> 600000.SH"""
    return f"{s[2:]}.{s[:2]}"


# ---- research data: one-request tables (replace) ------------------------------------------------------------------

def fx() -> str:
    d = ak("fx_central_parity_safe").astype(str)
    replace(d, DATA / "cn_flows" / "fx.parquet")
    return f"{len(d)} days of yuan rates"


def sectors() -> str:
    d = DATA / "cn_sectors"
    by_date, level1 = ak("stock_industry_clf_hist_sw").astype(str), ak("index_first_info_sw").astype(str)
    if len(by_date) < 10000:
        raise Stop(f"only {len(by_date)} sector rows: nothing saved")
    replace(by_date, d / "stock_sector_by_date.parquet")
    replace(level1, d / "level1.parquet")
    failed = []
    for c in (str(x).split(".")[0] for x in level1.iloc[:, 0]):
        try:
            replace(ak("index_hist_sw", symbol=c, period="day"), d / f"index_{c}.parquet")
        except Exception as e:  # noqa: BLE001 - one index must not stop the others; all failures are reported
            failed.append(c)
            say("failed", c, type(e).__name__, str(e)[:100])
        time.sleep(.3)
    if failed:
        raise Stop(f"sector indexes not updated: {', '.join(failed)}")
    return f"{len(by_date)} sector rows, {len(level1)} sector indexes"


def owner() -> str:
    d = ak("stock_hold_control_cninfo", symbol="全部").astype(str)
    replace(d, DATA / "cn_investors" / "owner.parquet")
    return f"{len(d)} controlling owners"


def investors() -> str:
    calls = {"margin": ("stock_margin_account_info", {}), "northbound": ("stock_hsgt_hist_em", {"symbol": "北向资金"}),
             "new_accounts": ("stock_account_statistics_em", {}), "market_pe": ("stock_a_ttm_lyr", {})}
    for n, (f, kw) in calls.items():
        replace(ak(f, **kw), DATA / "cn_investors" / f"{n}.csv")
    return f"{len(calls)} market-wide series"


# ---- research data: one file a request (resumable) -----------------------------------------------------------------

# Left Hong Kong. 06199 (China CNR) and 00300 (Kunming Machine) now belong to other companies: their old prices are not served.
LEFT_HK = {"06837": "600837", "00350": "000666", "00042": "000585", "01839": "301039", "06116": "603157", "01533": "002910"}
# Companies whose Hong Kong name differs from the mainland one
KNOWN = dict(x.split(":") for x in """03996:601868 00588:601588 00338:600688 00323:600808 01053:601005 00358:600362 00177:600377 00548:600548 00107:601107
00995:600012 00857:601857 00883:600938 00386:600028 01071:600027 01816:003816 00956:600956 01800:601800 06818:601818 01055:600029 00670:600115 02202:000002
01339:601319 03618:601077 06066:601066 00719:000756 06865:601865 01330:601330 02218:605198 06869:601869 06185:688185 06826:688366 01528:601828 01033:600871
01385:688385 01186:601186 02691:603093
01108:600876 01375:601375 01347:688347 00501:603501 02768:002768 09927:601127 01513:000513 06655:600801 02579:300919 00564:601717 01171:600188
02611:601211 00038:601038 02883:601808 00902:600011 01065:600874 01456:601456 00553:600775 00187:600860""".split())


def _quarters(first: str) -> list[str]:
    return [f"{d:%Y%m%d}" for d in pd.date_range(first, pd.Timestamp.today().normalize(), freq="QE")]


def _one_each(jobs: list[tuple[str, str, str, dict]]) -> str:
    """Ask for each (folder, file, akshare function, arguments) that is not on disk; stop after 4 failures in a row."""
    flows = DATA / "cn_flows"
    todo = [j for j in jobs if not (flows / j[0] / f"{j[1]}.parquet").exists()]
    streak, failed = 0, []
    for i, (folder, key, f, kw) in enumerate(todo, 1):
        try:
            save_new(_text(ak(f, **kw)), flows / folder / f"{key}.parquet")
            streak = 0
        except Exception as e:  # noqa: BLE001 - a period without data fails in many ways; it is tried again next run
            streak += 1
            failed.append(f"{folder} {key}")
            say(f"failed {folder} {key}: {type(e).__name__} {str(e)[:120]}")
            if streak >= 4:
                raise Stop(f"4 failures in a row, the last {folder} {key}: run again later") from None
            time.sleep(20 * streak)
        if i % 25 == 0 or i == len(todo):
            say(f"{i}/{len(todo)} {folder} {key}")
        time.sleep(1.2)
    return f"{len(todo) - len(failed)} new files of {len(jobs)}" + (f", not answered: {', '.join(failed)}" if failed else "")


def company_news() -> str:
    """Shareholder counts, profit warnings and early results, by quarter."""
    jobs = [("holders", q, "stock_zh_a_gdhs", {"symbol": q}) for q in _quarters("2012-12-31")]
    jobs += [(n, q, f, {"date": q}) for n, f in (("warnings", "stock_yjyg_em"), ("early", "stock_yjkb_em")) for q in _quarters("2007-12-31")]
    return _one_each(jobs)


def etf_shares() -> str:
    """Shares of every Shanghai fund on the last trading day of each finished week."""
    cal = pd.to_datetime(pd.read_csv(_need(DATA / "qlib" / "cn_qlib" / "calendars" / "day.txt", "that builds cn_qlib"), header=None)[0])
    cal = cal[(cal >= "2012-01-01") & (cal <= pd.Timestamp.today())]
    week = cal.groupby(cal.dt.to_period("W")).last()
    week = week[[p.end_time < pd.Timestamp.now() for p in week.index]]
    return _one_each([("etf_shanghai", f"{d:%Y%m%d}", "fund_etf_scale_sse", {"date": f"{d:%Y%m%d}"}) for d in week])


def hk_prices() -> str:
    """The list of companies in both markets (once), and each one's Hong Kong prices, companies that left included."""
    pairs = DATA / "cn_flows" / "ah_pairs.parquet"
    if not pairs.exists():
        save_new(ak("stock_zh_ah_name_tx").astype(str), pairs)
    codes = [*pd.read_parquet(pairs)["代码"], *LEFT_HK]
    return _one_each([("h_price", c, "stock_hk_hist_sina", {"symbol": c, "adjust": ""}) for c in dict.fromkeys(codes)])


def match_names(pairs: pd.DataFrame, owners: pd.DataFrame) -> pd.DataFrame:
    """Each Hong Kong share (h) with its mainland share (a): by today's company name, or from KNOWN and LEFT_HK."""
    def clean(s):
        return re.sub(r"\s|股份$|集团$|[-ＡA]$|-[UWB]+$|^\*?ST", "", str(s))

    by = {clean(n): c for c, n in zip(owners["证券代码"], owners["证券简称"])}
    p = pairs.drop_duplicates("代码")
    t = pd.DataFrame({"h": p["代码"], "name": p["名称"]})
    t["a"] = [KNOWN.get(c) or by.get(clean(n)) for c, n in zip(t.h, t.name)]
    t = pd.concat([t, pd.DataFrame({"h": list(LEFT_HK), "name": "left Hong Kong", "a": list(LEFT_HK.values())})], ignore_index=True)
    t["a"] = t.a.map(lambda c: None if c is None or c != c else ("SH" if c[0] == "6" else "SZ") + c)
    return t


def hk_match() -> str:
    """Built once. The pairs decide what a study reads, so an existing file is never rebuilt here."""
    f = DATA / "cn_flows" / "ah_match.parquet"
    if f.exists():
        return "the pairs are already matched and stay as they are"
    t = match_names(pd.read_parquet(_need(DATA / "cn_flows" / "ah_pairs.parquet", "china-hk")),
                    pd.read_parquet(_need(DATA / "cn_investors" / "owner.parquet", "china-market")))
    save_new(t, f)
    return f"{t.a.notna().sum()} of {len(t)} pairs matched; none for {t[t.a.isna()].name.tolist()}"


def hk_dividends() -> str:
    flows, new, none = DATA / "cn_flows", 0, []
    for h in pd.read_parquet(_need(flows / "ah_match.parquet", "china-hk")).dropna().h:
        f = flows / "h_dividend" / f"{h}.parquet"
        if f.exists():
            continue
        for k in range(3):
            try:
                save_new(ak("stock_hk_dividend_payout_em", symbol=h).astype(str), f)
                new += 1
                break
            except Exception as e:  # noqa: BLE001 - a company that never paid also ends here
                say("no dividends", h, type(e).__name__, str(e)[:60])
                time.sleep(3)
        else:
            none.append(h)
        time.sleep(.7)
    return f"{new} new files" + (f", none for {', '.join(none)}" if none else "")


def state_holders() -> str:
    """State shareholders among the ten largest holders of tradable shares, with publish dates: one file a type and year."""
    cols = ("SECUCODE,END_DATE,NOTICE_DATE,UPDATE_DATE,HOLDER_NAME,HOLDER_CODE,HOLDER_NEWTYPE,HOLDER_RANK,HOLD_NUM,"
            "FREE_HOLDNUM_RATIO,HOLD_NUM_CHANGE,HOLDER_STATE,SHARES_TYPE,HOLDER_MARKET_CAP")
    new = 0
    for kind, label in (("team", "国家队"), ("social", "社保")):
        for y in range(LAST_HOLDER_YEAR, 2006, -1):
            f = DATA / "cn_flows" / "state_holders" / f"{kind}_{y}.parquet"
            if f.exists():
                continue
            d = eastmoney("RPT_F10_EH_FREEHOLDERS", cols, f"(HOLDER_NEWTYPE=\"{label}\")(END_DATE>='{y}-01-01')(END_DATE<='{y}-12-31')",
                          "END_DATE,SECUCODE,HOLDER_RANK", .6)
            save_new(d, f)
            new += 1
            say(kind, y, len(d), "rows")
    return f"{new} new files, to {LAST_HOLDER_YEAR}"


# ---- research data: company reports --------------------------------------------------------------------------------

STATEMENTS = {
    "cash": ("RPT_DMSK_FN_CASHFLOW", "NETCASH_OPERATE,CONSTRUCT_LONG_ASSET"),
    "income": ("RPT_DMSK_FN_INCOME", "TOTAL_OPERATE_INCOME,OPERATE_COST,PARENT_NETPROFIT,DEDUCT_PARENT_NETPROFIT,OPERATE_PROFIT"),
    "balance": ("RPT_DMSK_FN_BALANCE", "TOTAL_ASSETS,TOTAL_LIABILITIES,TOTAL_EQUITY,INVENTORY,ACCOUNTS_RECE,MONETARYFUNDS"),
}


def deadline(q: pd.Timestamp) -> pd.Timestamp:
    """The last day a report of quarter `q` may be published."""
    month, day = {3: (4, 30), 6: (8, 31), 9: (10, 31), 12: (4, 30)}[q.month]
    return pd.Timestamp(q.year + (q.month == 12), month, day)


def statements(now: pd.Timestamp | None = None) -> str:
    """Income, balance and cash tables of every listed company, one file a table and quarter, newest first. A quarter is
    fetched only after its deadline, so that a file is complete. NOTICE_DATE is sometimes that of a later reprint:
    take the earliest of the three tables, or cn_statements/dates."""
    now = now or pd.Timestamp.now()
    root = DATA / "cn_statements"
    new = 0
    for q in pd.date_range("2005-12-31", now, freq="QE")[::-1]:
        for t, (report, cols) in STATEMENTS.items():
            f = root / t / f"{q:%Y%m%d}.parquet"
            if f.exists() or deadline(q) >= now.normalize():
                continue
            d = eastmoney(report, f"SECUCODE,REPORT_DATE,NOTICE_DATE,{cols}", f"(REPORT_DATE='{q:%Y-%m-%d}')(SECURITY_TYPE_CODE=\"058001001\")", "SECUCODE")
            if d.empty:
                raise Stop(f"nothing for {t} {q:%Y-%m-%d}")
            save_new(d, f)
            new += 1
            say(t, f"{q:%Y-%m-%d}", len(d), "rows")
    return f"{new} new files"


def report_dates() -> str:
    """The first real publish date of every report. It appears the evening before ACTUAL_PUBLISH_DATE."""
    cols, new = "SECUCODE,SECURITY_CODE,REPORT_DATE,FIRST_APPOINT_DATE,ACTUAL_PUBLISH_DATE,SECURITY_TYPE_CODE,IS_PUBLISH", 0
    for q in pd.date_range("2005-12-31", LAST_REPORT_DATES, freq="QE")[::-1]:
        f = DATA / "cn_statements" / "dates" / f"{q:%Y%m%d}.parquet"
        if f.exists():
            continue
        d = eastmoney("RPT_PUBLIC_BS_APPOIN", cols, f"(REPORT_DATE='{q:%Y-%m-%d}')", "SECURITY_CODE")
        if d.empty:
            say(f"{q:%Y-%m-%d} nothing there")
            continue
        save_new(d, f)
        new += 1
        say("dates", f"{q:%Y-%m-%d}", len(d), "rows")
    return f"{new} new files, to {LAST_REPORT_DATES}"


def audit() -> str:
    """Yearly audit opinions. NOTICE_DATE is wrong for old years (the next report's)."""
    d = by_codes("RPT_F10_FINANCE_GBALANCE", "SECUCODE,REPORT_DATE,NOTICE_DATE,OPINION_TYPE", "SECUCODE", [secucode(s) for s in members()],
                 "SECUCODE,REPORT_DATE", '(REPORT_TYPE="年报")').drop_duplicates(["SECUCODE", "REPORT_DATE"])
    replace(d, DATA / "cn_statements" / "audit_opinion.parquet")
    return f"{len(d)} yearly opinions of {d.SECUCODE.nunique()} companies"


def _any_kind(what: str, columns: str | dict, codes: list[str], extra: str = "") -> pd.DataFrame:
    """Eastmoney's company pages have a table for each kind of company: general, bank, broker, insurer. The first that
    answers for a company counts."""
    parts, left = [], list(codes)
    for k in "GBSI":
        if not left:
            break
        cols = columns[k] if isinstance(columns, dict) else columns
        d = by_codes(f"RPT_F10_FINANCE_{k}{what}", f"SECUCODE,REPORT_DATE,NOTICE_DATE,{cols}", "SECUCODE", left, "SECUCODE,REPORT_DATE", extra)
        if len(d):
            parts.append(d)
            left = [c for c in left if c not in set(d.SECUCODE)]
    if not parts:
        raise Stop(f"no {what} answer for any of {len(codes)} companies")
    return pd.concat(parts, ignore_index=True).drop_duplicates(["SECUCODE", "REPORT_DATE"])


def _joined(tables: dict[str, str | dict], codes: list[str], prefix: str) -> pd.DataFrame:
    t = None
    for what, cols in tables.items():
        d = _any_kind(what, cols, codes)
        if "OPERATE_INCOME" in d:  # banks, brokers and insurers call their sales this
            sales = d.pop("OPERATE_INCOME")
            d["TOTAL_OPERATE_INCOME"] = d["TOTAL_OPERATE_INCOME"].fillna(sales) if "TOTAL_OPERATE_INCOME" in d else sales
        d = d.rename(columns={"NOTICE_DATE": f"{prefix}{what}"})
        t = d if t is None else t.merge(d, on=["SECUCODE", "REPORT_DATE"], how="outer")
    return t


def fill() -> str:
    """Companies the tables of `statements` and `audit` leave out (mostly dead ones, banks and insurers), from
    Eastmoney's company pages. Written beside the main files."""
    root = DATA / "cn_statements"
    files = sorted((root / "income").glob("*.parquet"))
    if not files:
        raise Stop("cn_statements/income is empty: run the step statements first")
    have = set(pd.concat([pd.read_parquet(f, columns=["SECUCODE"]) for f in files]).SECUCODE)
    every = [secucode(s) for s in members()]
    hole = [c for c in every if c not in have]
    done = []
    if hole:
        first = _joined({"INCOME": "PARENT_NETPROFIT", "CASHFLOW": "NETCASH_OPERATE", "BALANCE": "TOTAL_EQUITY"}, hole, "n_")
        second = _joined({"INCOME": {"G": "TOTAL_OPERATE_INCOME,OPERATE_COST", "B": "OPERATE_INCOME", "S": "OPERATE_INCOME", "I": "OPERATE_INCOME"},
                          "BALANCE": "TOTAL_ASSETS,TOTAL_LIABILITIES"}, sorted(first.SECUCODE.unique()), "n2_")
        replace(first, root / "statements_filled.parquet")
        replace(second, root / "statements_filled2.parquet")
        done.append(f"figures of {first.SECUCODE.nunique()} of {len(hole)} companies")
    no_opinion = set(every) - set(pd.read_parquet(_need(root / "audit_opinion.parquet", "china-reports")).SECUCODE)
    if no_opinion:
        d = _any_kind("BALANCE", "OPINION_TYPE", sorted(no_opinion), '(REPORT_TYPE="年报")')
        replace(d, root / "audit_opinion_filled.parquet")
        done.append(f"opinions of {d.SECUCODE.nunique()} of {len(no_opinion)}")
    return "; ".join(done) or "nothing to fill"


def dividends() -> str:
    """Cash dividends and share splits of every index member. Companies Eastmoney leaves out are counted."""
    cols = ("SECURITY_CODE,SECURITY_NAME_ABBR,REPORT_DATE,PLAN_NOTICE_DATE,EQUITY_RECORD_DATE,EX_DIVIDEND_DATE,PRETAX_BONUS_RMB,"
            "BONUS_IT_RATIO,BONUS_RATIO,IT_RATIO,TOTAL_SHARES,ASSIGN_PROGRESS,IMPL_PLAN_PROFILE")
    codes = sorted({s[2:] for s in members()})
    d = by_codes("RPT_SHAREBONUS_DET", cols, "SECURITY_CODE", codes, "SECURITY_CODE,REPORT_DATE", batch=50)
    replace(d, DATA / "cn_flows" / "a_dividend.parquet")
    return f"{len(d)} rows for {d.SECURITY_CODE.nunique()} of {len(codes)} companies"


# ---- fresh data (cn_paper) -----------------------------------------------------------------------------------------

def fresh_prices() -> str:
    """The newest price release (about 580 MB, checksum tested) in place of the fresh copy. The old folder is moved
    aside first and comes back if anything fails."""
    p = DATA / "cn_paper"
    with _open(PRICE_RELEASE) as r:
        url = {x["name"]: x["browser_download_url"] for x in json.load(r)["assets"]}
    if not {"qlib_bin.manifest.json", "qlib_bin.tar.gz"} <= set(url):
        raise Stop("the newest price release is still being uploaded: run again later")
    with _open(url["qlib_bin.manifest.json"]) as r:
        m = json.load(r)
    known = p / "release.json"
    if known.exists() and (p / "qlib").is_dir() and json.loads(known.read_text(encoding="utf-8"))["release_tag"] == m["release_tag"]:
        return f"prices already to {m['target_trade_date']}"
    p.mkdir(parents=True, exist_ok=True)
    archive, new, old, live = p / "qlib_bin.tar.gz", p / "qlib_new", p / "qlib_old", p / "qlib"
    if old.exists() and not live.exists():
        old.rename(live)  # a run was killed between the two moves
    h = hashlib.sha256()
    try:
        with _open(url["qlib_bin.tar.gz"]) as s, open(archive, "wb") as o:
            while b := s.read(1 << 20):
                o.write(b)
                h.update(b)
        if m["archive_sha256"] != "sha256:" + h.hexdigest():
            raise Stop("the price archive has a wrong checksum: the old prices stay")
        shutil.rmtree(new, ignore_errors=True)
        with tarfile.open(archive) as t:
            t.extractall(new, filter="data")
        top = next((d.parent.parent for d in new.rglob("day.txt")), None)
        if top is None:
            raise Stop("the price archive has no calendar: the old prices stay")
        shutil.rmtree(old, ignore_errors=True)
        if live.exists():
            live.rename(old)
        try:
            top.rename(live)
        except OSError:
            if old.exists():
                old.rename(live)
            raise
    finally:
        archive.unlink(missing_ok=True)
        shutil.rmtree(new, ignore_errors=True)
    known.write_text(json.dumps(m), encoding="utf-8")
    shutil.rmtree(old, ignore_errors=True)
    return f"prices to {m['target_trade_date']}"


def fresh_through(day: str) -> str:
    """Stop unless the fresh prices (cn_paper) reach `day` (YYYY-MM-DD): a month-end run for that day is not done before
    its prices are out, so a scheduler tries again instead of calling it finished."""
    f = DATA / "cn_paper" / "release.json"
    to = json.loads(f.read_text(encoding="utf-8"))["target_trade_date"] if f.exists() else ""
    if to < day:
        raise Stop(f"the price release covers only {to or 'nothing yet'}, not {day}: run again later")
    return f"prices reach {day} (release to {to})"


def fresh_hk() -> str:
    """Hong Kong prices of every pair again; a file younger than 8 hours is kept."""
    folder, pairs = DATA / "cn_paper" / "h_price", pd.read_parquet(_need(DATA / "cn_flows" / "ah_match.parquet", "china-hk")).dropna()
    failed = []
    for h in pairs.h:
        f = folder / f"{h}.parquet"
        if f.exists() and time.time() - f.stat().st_mtime < 8 * 3600:
            continue
        try:
            d = ak("stock_hk_hist_sina", symbol=h, adjust="")
            d["date"] = d["date"].astype(str)
            _write(d, f)
        except Exception as e:  # noqa: BLE001 - a share that left Hong Kong keeps its old prices
            failed.append(h)
            say("failed", h, type(e).__name__, str(e)[:80])
            source = DATA / "cn_flows" / "h_price" / f"{h}.parquet"
            if not f.exists() and source.exists():
                f.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, f)
            if len(failed) >= 8:
                raise Stop("8 Hong Kong prices failed: run again later") from None
        time.sleep(1)
    return f"Hong Kong prices of {len(pairs)} pairs" + (f", old ones kept for {', '.join(failed)}" if failed else "")


def fresh_other() -> str:
    rates, by_date = ak("fx_central_parity_safe").astype(str), ak("stock_industry_clf_hist_sw").astype(str)
    if len(by_date) < 10000 or rates.empty:
        raise Stop(f"only {len(by_date)} sector rows and {len(rates)} rates: nothing saved")
    _write(rates, DATA / "cn_paper" / "fx.parquet")
    _write(by_date, DATA / "cn_paper" / "sectors.parquet")
    return "rates and sectors"


def fresh_values(day: str, today: pd.Timestamp | None = None) -> str:
    """Book value and close of every A share on `day`, saved once. Uses XunXiaoTong `daily_basic` by default when
    XUNXIAOTONG_KEY is configured; falls back to Eastmoney (within 5 days) otherwise."""
    d = pd.Timestamp(day)
    f = DATA / "cn_paper" / "values" / f"{d:%Y%m%d}.parquet"
    if f.exists():
        return f"the values of {day} are already saved and stay as they are"
    age = ((today or pd.Timestamp.today()).normalize() - d).days
    if not 0 <= age <= 5:
        raise Stop(f"{day} is {'in the future' if age < 0 else 'too old: the site may already hold later reports for it'}")
    _, key = _load_xunxiaotong()
    if key:
        x = ts("daily_basic", fields="ts_code,pb,close", trade_date=f"{d:%Y%m%d}")
        if len(x) <= 5000:
            raise Stop(f"only {len(x)} companies for {day}: not a trading day, or not out yet")
        x.index = x.ts_code.str[-2:] + x.ts_code.str[:6]
        save_new(x[["pb", "close"]].astype(float), f)
        return f"book values of {len(x)} companies on {day} (XunXiaoTong)"
    x = eastmoney("RPT_VALUEANALYSIS_DET", "SECUCODE,PB_MRQ,CLOSE_PRICE", f"(TRADE_DATE='{d:%Y-%m-%d}')", "SECURITY_CODE")
    if len(x) <= 5000:
        raise Stop(f"only {len(x)} companies for {day}: not a trading day, or not out yet")
    x.index = x.SECUCODE.str[-2:] + x.SECUCODE.str[:6]
    save_new(x.rename(columns={"PB_MRQ": "pb", "CLOSE_PRICE": "close"})[["pb", "close"]].astype(float), f)
    return f"book values of {len(x)} companies on {day}"


# ---- XunXiaoTong (default China A-share Tushare relay) ------------------------------------------------------------

PAGE_CAPS = {"cashflow_vip": 6400}  # Tushare silently caps cashflow_vip at 6,400 rows/call (24 quarters truncated before fix)
MAX_PAGES = 20


def ts_all(api_name: str, fields: str = "", **params) -> pd.DataFrame:
    """`ts` for an answer that may be cut at the endpoint's cap for one call: Tushare stops at a round number of rows
    without saying so (`balancesheet_vip` at 7,000 on a quarter of about 8,650, `cashflow_vip` at 6,400 on 24 quarters
    seen 2027-01-01). Paginates with `offset` when a page hits `PAGE_CAPS[api_name]` or a round multiple of 1,000."""
    cap = PAGE_CAPS.get(api_name)
    pages = [ts(api_name, fields=fields, **params)]
    for _ in range(MAX_PAGES - 1):
        n = len(pages[-1])
        hit_cap = (cap is not None and n == cap) or (n >= 1000 and n % 1000 == 0)
        if not hit_cap:
            break
        nxt = ts(api_name, fields=fields, offset=sum(map(len, pages)), **params)
        if nxt.empty:
            break
        pages.append(nxt)
    if len(pages) == 1:
        return pages[0]
    return pd.concat([x for x in pages if len(x)], ignore_index=True)


def _ts_trade_dates(start: str | None = None, end: str | None = None) -> list[str]:
    """Open SSE trading dates (YYYYMMDD) from XunXiaoTong `trade_cal`."""
    s = start or os.environ.get("CN_TUSHARE_START", "20150101")
    e = end or pd.Timestamp.today().strftime("%Y%m%d")
    cal = ts("trade_cal", exchange="SSE", start_date=s, end_date=e, is_open="1", fields="cal_date,is_open")
    if cal.empty:
        raise Stop(f"trade_cal returned no open dates for {s}..{e}")
    return sorted(cal["cal_date"].astype(str).unique().tolist())


def tushare_stock_basic() -> str:
    """Listed, delisted, and paused A-share master list (survivorship-free universe) via XunXiaoTong."""
    parts = [
        ts("stock_basic", list_status=st, fields="ts_code,symbol,name,area,industry,market,list_status,list_date,delist_date")
        for st in ("L", "D", "P")
    ]
    df = pd.concat([p for p in parts if not p.empty], ignore_index=True).drop_duplicates("ts_code")
    replace(df, DATA / "cn_tushare" / "stock_basic.parquet")
    n_delisted = int((df["list_status"] == "D").sum()) if "list_status" in df.columns else 0
    return f"{len(df)} stocks ({n_delisted} delisted)"


def month_trade_days(dates: list[str], n: int = 2) -> list[str]:
    """The first `n` trading days after each month end: the days a monthly book trades (and a day's delay)."""
    return [d for i, d in enumerate(dates) if any(0 <= i - k - 1 < i and dates[i - k - 1][:6] != dates[i - k][:6] for k in range(n))]


def _tushare_by_date(api_name: str, folder: str, fields: str = "", min_rows: int = 100,
                     only: Callable[[list[str]], list[str]] | None = None, since: str = "") -> str:
    """Download one Parquet per open trading day under DATA/cn_tushare/<folder>/<YYYYMMDD>.parquet (resumable).
    `only` picks the days wanted from the calendar (all by default); `since` (YYYYMMDD) skips the days before a
    dataset starts, which would otherwise be asked again on every run (they answer with no rows and no file is saved)."""
    out_dir = DATA / "cn_tushare" / folder
    out_dir.mkdir(parents=True, exist_ok=True)
    dates = _ts_trade_dates()
    if since:
        dates = [d for d in dates if d >= since]
    if only:
        dates = only(dates)
    todo = [d for d in dates if not (out_dir / f"{d}.parquet").exists()]
    limit = int(os.environ.get("CN_TUSHARE_DAYS") or 0)
    if limit > 0:
        todo = todo[-limit:]  # newest missing days first when bounded
    saved, empty = 0, []
    for d in todo:
        df = ts_all(api_name, fields=fields, trade_date=d)
        if len(df) < min_rows:
            empty.append(d)
            continue
        save_new(df, out_dir / f"{d}.parquet")
        saved += 1
    return f"{saved} new days of {len(todo)} missing in cn_tushare/{folder}" + (f" ({len(empty)} sparse/empty skipped)" if empty else "")


def _need_asof(*folders: str) -> None:
    """With `--asof` (CN_ASOF), a day step is not done until that day's file is there: Tushare answers a day it has not
    published yet with no rows, which `_tushare_by_date` skips without failing, so the job desk would record the day as
    done and never try again (the old `china-fresh --through`)."""
    asof = _env_asof()
    if not asof:
        return
    ymd = asof.replace("-", "")
    missing = [f for f in folders if not (DATA / "cn_tushare" / f / f"{ymd}.parquet").exists()]
    if missing:
        raise Stop(f"no {', '.join(missing)} for {asof} yet (not published, or not a trading day): run again later")


def tushare_daily_basic() -> str:
    r = _tushare_by_date("daily_basic", "daily_basic")
    _need_asof("daily_basic")
    return r


def tushare_stk_limit() -> str:
    """Every day by default; CN_TUSHARE_LIMIT_DAYS=trade fetches only the first two trading days after each month end,
    the days a monthly book trades (about a tenth of the calls); a later run without it fills in the rest."""
    trade = os.environ.get("CN_TUSHARE_LIMIT_DAYS", "").strip().lower() == "trade"
    return _tushare_by_date("stk_limit", "stk_limit", only=month_trade_days if trade else None)


def tushare_daily_prices() -> str:
    r1 = _tushare_by_date("daily", "daily")
    r2 = _tushare_by_date("adj_factor", "adj_factor")
    _need_asof("daily", "adj_factor")
    return f"{r1}; {r2}"


def tushare_moneyflow() -> str:
    return _tushare_by_date("moneyflow", "moneyflow")


def tushare_margin_detail() -> str:
    return _tushare_by_date("margin_detail", "margin_detail")


def tushare_sw_index() -> str:
    r1 = _tushare_by_date("sw_daily", "sw_daily", min_rows=10)
    r2 = _tushare_by_date("index_dailybasic", "index_dailybasic", min_rows=5)
    return f"{r1}; {r2}"


def tushare_vip_statements(now: pd.Timestamp | None = None) -> str:
    """Quarterly full-market VIP financial tables (listed + delisted, with ann_date / f_ann_date) via XunXiaoTong.

    Automatically re-fetches and supersedes any existing file whose row count matches a known silent page cap
    (e.g. `cashflow_vip` at 6,400 rows before pagination was fixed).
    """
    now = (now or pd.Timestamp.today()).normalize()
    start = os.environ.get("CN_TUSHARE_VIP_START", "2010-12-31")
    apis = ("income_vip", "balancesheet_vip", "cashflow_vip", "fina_indicator_vip", "forecast_vip")
    saved, healed = 0, 0
    for q in pd.date_range(start, now, freq="QE"):
        if now < deadline(q):
            continue
        period = f"{q:%Y%m%d}"
        for api in apis:
            f = DATA / "cn_tushare" / api / f"{period}.parquet"
            cap = PAGE_CAPS.get(api)
            if f.exists():
                if cap is not None and len(pd.read_parquet(f, columns=["ts_code"])) == cap:
                    df = ts_all(api, period=period)
                    if len(df) > cap:
                        replace(df, f)
                        healed += 1
                continue
            df = ts_all(api, period=period)
            if df.empty:
                continue
            save_new(df, f)
            saved += 1
    return f"{saved} new quarterly VIP files in cn_tushare" + (f" ({healed} truncated files healed)" if healed else "")


def _tushare_by_param_date(api_name: str, folder: str, date_param: str, min_rows: int = 1) -> str:
    """Resumable daily pull for endpoints keyed by a non-trade_date parameter (e.g. report_date, ann_date)."""
    out_dir = DATA / "cn_tushare" / folder
    out_dir.mkdir(parents=True, exist_ok=True)
    dates = _ts_trade_dates()
    todo = [d for d in dates if not (out_dir / f"{d}.parquet").exists()]
    limit = int(os.environ.get("CN_TUSHARE_DAYS") or 0)
    if limit > 0:
        todo = todo[-limit:]
    saved = 0
    for d in todo:
        df = ts_all(api_name, **{date_param: d})
        if len(df) < min_rows:
            continue
        save_new(df, out_dir / f"{d}.parquet")
        saved += 1
    return f"{saved} new days of {len(todo)} missing in cn_tushare/{folder}"


def tushare_report_rc() -> str:
    """Broker earnings forecasts & revisions (report_rc) by report_date."""
    return _tushare_by_param_date("report_rc", "report_rc", "report_date", min_rows=1)


def tushare_share_float() -> str:
    """Lock-up expiry announcements (share_float) by ann_date."""
    return _tushare_by_param_date("share_float", "share_float", "ann_date", min_rows=1)


def tushare_cb_market() -> str:
    """Convertible bonds master (incl. delisted/redeemed) + daily market prices (cb_basic, cb_daily)."""
    basic = ts("cb_basic")
    replace(basic, DATA / "cn_tushare" / "cb_basic.parquet")
    daily = _tushare_by_date("cb_daily", "cb_daily", min_rows=10)
    return f"{len(basic)} convertible bonds; {daily}"


def tushare_reference(today: pd.Timestamp | None = None) -> str:
    """The small whole-market tables the factor and Silver jobs read, replaced each run, about 65 calls: the SSE
    calendar to the end of the year (so a month end is known on its day), CSI 300, 500 and 1000 closes, their members
    month by month (`index_weight`), Shenwan 2021 sector membership with its dates, and every company name with its dates (ST)."""
    today = (today or pd.Timestamp.today()).normalize()
    end, out = f"{today:%Y%m%d}", DATA / "cn_tushare"
    cal = ts("trade_cal", exchange="SSE", start_date="20040101", end_date=f"{today.year}1231", fields="cal_date,is_open")
    idx = pd.concat([ts_all("index_daily", ts_code=c, start_date="20040101", end_date=end) for c in INDEXES], ignore_index=True)
    w = pd.concat([ts_all("index_weight", index_code=c, start_date=f"{y}0101", end_date=f"{y}1231")
                   for c in INDEXES for y in range(INDEX_START.get(c, 2005), today.year + 1)], ignore_index=True)
    sw = pd.concat([ts_all("index_member_all", is_new=x) for x in ("Y", "N")], ignore_index=True)
    names = ts_all("namechange", fields="ts_code,name,start_date,end_date,ann_date,change_reason")
    for df, f, least in ((cal, "trade_cal", 5000), (idx, "index_daily", 8000), (w, "index_weight", 100000), (sw, "sw_members", 5000), (names, "namechange", 10000)):
        if len(df) < least:
            raise Stop(f"{f}: only {len(df)} rows, expected at least {least}; nothing replaced")
    for df, f in ((cal, "trade_cal"), (idx, "index_daily"), (w, "index_weight"), (sw, "sw_members"), (names, "namechange")):
        replace(df, out / f"{f}.parquet")
    return (f"calendar {len(cal)} days, index closes {len(idx)}, index members {len(w)} rows to {w.trade_date.max()}, "
            f"Shenwan members {len(sw)}, name changes {len(names)}")


# ---- Bronze additions (HK daily, SAFE FX, daily manifest) & Silver builders ------------------------------------------

def _env_asof() -> str:
    """Explicit `--asof` date from CN_ASOF, else empty string."""
    return os.environ.get("CN_ASOF", "").strip()


def tushare_hk_tradecal(today: pd.Timestamp | None = None) -> str:
    """HKEX trading calendar through the end of the year (`cn_tushare/hk_tradecal.parquet`)."""
    today = (today or pd.Timestamp.today()).normalize()
    cal = ts("hk_tradecal", start_date="20100101", end_date=f"{today.year}1231", fields="cal_date,is_open,pretrade_date")
    if len(cal) < 1000:
        raise Stop(f"hk_tradecal: only {len(cal)} rows; nothing replaced")
    replace(cal, DATA / "cn_tushare" / "hk_tradecal.parquet")
    return f"HK calendar {len(cal)} days"


def tushare_hk_daily() -> str:
    """Incremental HK daily bars via Tushare `hk_daily` (1 call/day covers all ~2,021 HK stocks; capped at 1 call/min)."""
    global _LAST_HK_DAILY_CALL
    from . import etl_manifest as em

    out_dir = DATA / "cn_tushare" / "hk_daily"
    out_dir.mkdir(parents=True, exist_ok=True)
    asof = _env_asof()
    end_ymd = (asof or pd.Timestamp.today().strftime("%Y-%m-%d")).replace("-", "")
    start_ymd = os.environ.get("CN_TUSHARE_HK_START", "20261228").replace("-", "")
    cal_path = DATA / "cn_tushare" / "hk_tradecal.parquet"
    if not cal_path.is_file():
        tushare_hk_tradecal()
    cal = pd.read_parquet(cal_path)
    dates = sorted(cal.loc[(cal["is_open"].astype(int) == 1) & (cal["cal_date"].astype(str) >= start_ymd) & (cal["cal_date"].astype(str) <= end_ymd), "cal_date"].astype(str).unique().tolist())
    todo = [d for d in dates if not (out_dir / f"{d}.parquet").exists()]
    limit = int(os.environ.get("CN_TUSHARE_DAYS") or 0)
    if limit > 0:
        todo = todo[-limit:]
    saved = 0
    for d in todo:
        if _LAST_HK_DAILY_CALL > 0:
            gap = HK_DAILY_PAUSE - (time.monotonic() - _LAST_HK_DAILY_CALL)
            if gap > 0:
                time.sleep(gap)
        _LAST_HK_DAILY_CALL = time.monotonic()
        for wait in (*HK_DAILY_RETRY_WAITS, None):
            try:
                df = ts("hk_daily", trade_date=d)
                break
            except Stop as e:
                # Measured 2027-01-01: a second call 62 s after the first is still refused (40203), so the relay's
                # "1 a minute" window is longer than a minute. Wait longer each time instead of failing the step into
                # the desk's hour-long retry; a few days a month is all this job ever asks for.
                if "40203" not in str(e) or wait is None:
                    raise
                say(f"hk_daily {d}: refused by the once-a-minute cap; waiting {wait:.0f} s")
                time.sleep(wait)
                _LAST_HK_DAILY_CALL = time.monotonic()
        if len(df) < 1000:
            raise Stop(f"hk_daily {d}: only {len(df)} rows (< 1000), not saved")
        if df.duplicated("ts_code").any():
            raise Stop(f"hk_daily {d}: duplicate ts_code rows, not saved")
        if not (df["trade_date"].astype(str) == d).all():
            raise Stop(f"hk_daily {d}: trade_date mismatch, not saved")
        save_new(df, out_dir / f"{d}.parquet")
        saved += 1
    if asof and dates:
        latest = dates[-1]
        latest_f = out_dir / f"{latest}.parquet"
        if not latest_f.is_file():
            raise Stop(f"hk_daily missing {latest_f}")
        df_l = pd.read_parquet(latest_f, columns=["ts_code"])
        em.write_manifest(
            DATA,
            dataset="cn-hk-daily",
            layer="bronze",
            asof=asof,
            source="xunxiaotong-tushare:hk_daily",
            artifacts=[{"path": latest_f, "rows": len(df_l)}],
            checks={"min_rows": len(df_l) >= 1000, "no_dupes": not df_l.duplicated("ts_code").any()},
            meta={"hk_target": f"{latest[:4]}-{latest[4:6]}-{latest[6:8]}"},
        )
    return f"{saved} new HK days of {len(todo)} missing in cn_tushare/hk_daily"


def fresh_fx() -> str:
    """SAFE central parity FX rates (`cn_paper/fx.parquet`): the one feed Tushare lacks. Validates & emits Bronze manifest."""
    from . import etl_manifest as em

    rates = ak("fx_central_parity_safe").astype(str)
    if rates.empty or "港元" not in rates.columns or "日期" not in rates.columns:
        raise Stop("fx_central_parity_safe returned empty or unexpected columns: nothing saved")
    hkd = pd.to_numeric(rates["港元"], errors="coerce").dropna()
    latest = str(rates["日期"].max())[:10]
    asof = _env_asof() or latest
    fresh_ok = True
    if _env_asof():
        fresh_ok = latest >= f"{pd.Timestamp(asof) - pd.Timedelta(days=5):%Y-%m-%d}"
    checks = {"min_rows": len(rates) >= 1000, "positive_hkd": bool(len(hkd) and (hkd > 0).all()), "fresh": fresh_ok}
    if not all(checks.values()):
        raise Stop(f"cn-fx ({asof}) failed DQ checks: {checks} (rows={len(rates)}, latest={latest})")
    dest = DATA / "cn_paper" / "fx.parquet"
    _write(rates, dest)
    em.write_manifest(
        DATA,
        dataset="cn-fx",
        layer="bronze",
        asof=asof,
        source="akshare:fx_central_parity_safe",
        artifacts=[{"path": dest, "rows": len(rates)}],
        checks=checks,
        meta={"latest_date": latest},
    )
    return f"{len(rates)} days of SAFE rates (to {latest})"


def tushare_daily_manifest() -> str:
    """Validate Bronze A-share daily files for `CN_ASOF` (or latest `daily/` file) and emit `_ready/cn-daily/<asof>.json`."""
    from . import china_silver as cs
    from . import etl_manifest as em

    asof = _env_asof() or cs.latest_open_day(DATA)
    ymd = asof.replace("-", "")
    arts = []
    checks: dict[str, bool] = {}
    for folder in ("daily", "adj_factor", "daily_basic"):
        f = DATA / "cn_tushare" / folder / f"{ymd}.parquet"
        if not f.is_file():
            raise Stop(f"missing {f}: run china-tushare first")
        df = pd.read_parquet(f, columns=["ts_code"])
        checks[f"{folder}_min_rows"] = len(df) >= 5000
        checks[f"{folder}_no_dupes"] = not df.duplicated("ts_code").any()
        arts.append({"path": f, "rows": len(df)})
    em.write_manifest(DATA, dataset="cn-daily", layer="bronze", asof=asof, source="xunxiaotong-tushare", artifacts=arts, checks=checks)
    return f"cn-daily manifest ready for {asof}"


def silver_qlib() -> str:
    from . import china_silver as cs

    asof = _env_asof() or cs.latest_open_day(DATA)
    rel = cs.build_qlib(DATA, asof)
    return f"cn-qlib built to {asof} ({rel['days']} days, {rel['stocks_on_asof']} stocks, members {rel['members']})"


def silver_sectors() -> str:
    from . import china_silver as cs

    asof = _env_asof() or cs.latest_open_day(DATA)
    r = cs.build_sectors(DATA, asof)
    return f"cn-sectors built for {asof} ({r['rows']} rows, {r['l1_sectors']} L1 sectors)"


def silver_hk() -> str:
    from . import china_silver as cs

    asof = _env_asof() or cs.latest_open_day(DATA)
    r = cs.merge_hk_prices(DATA, asof)
    return f"cn-hk merged for {asof} ({r['fresh_active']}/{r['active_total']} active pairs reach {r['hk_target']})"


def silver_values() -> str:
    from . import china_silver as cs

    asof = _env_asof() or cs.latest_open_day(DATA)
    r = cs.extract_values(DATA, asof)
    return f"cn-values {'reused' if r['reused'] else 'saved'} for {asof} ({r['rows']} stocks)"


def tushare_top_list() -> str:
    """Dragon-tiger list (top_list) by trade_date."""
    return _tushare_by_date("top_list", "top_list", min_rows=1)


# stk_factor_pro's 261 columns: 27 repeat our daily/daily_basic (already on disk), 4 are day counts, and 230 are 78 measures in
# three price adjustments: the 4 prices and 74 chart indicators. Only one adjustment is kept (hfq, back-adjusted: the series the indicators were computed on
# and the one a study can use as it stands) plus the four day counts, so a day is 84 columns and ~3.4 MB, not 261 and
# ~9.8 MB. The relay still builds the whole answer and the call still takes ~40 s (39 against 50 measured), so this
# saves disk, not relay time.
STK_FACTOR_PRO_FIELDS = (
    "ts_code,trade_date,open_hfq,high_hfq,low_hfq,close_hfq,asi_hfq,asit_hfq,atr_hfq,bbi_hfq,"
    "bias1_hfq,bias2_hfq,bias3_hfq,boll_lower_hfq,boll_mid_hfq,boll_upper_hfq,brar_ar_hfq,brar_br_hfq,"
    "cci_hfq,cr_hfq,dfma_dif_hfq,dfma_difma_hfq,dmi_adx_hfq,dmi_adxr_hfq,dmi_mdi_hfq,dmi_pdi_hfq,"
    "dpo_hfq,madpo_hfq,ema_hfq_10,ema_hfq_20,ema_hfq_30,ema_hfq_5,ema_hfq_60,ema_hfq_90,ema_hfq_250,"
    "emv_hfq,maemv_hfq,expma_12_hfq,expma_50_hfq,kdj_hfq,kdj_d_hfq,kdj_k_hfq,ktn_down_hfq,ktn_mid_hfq,"
    "ktn_upper_hfq,ma_hfq_10,ma_hfq_20,ma_hfq_30,ma_hfq_5,ma_hfq_60,ma_hfq_90,ma_hfq_250,"
    "macd_hfq,macd_dea_hfq,macd_dif_hfq,mass_hfq,ma_mass_hfq,mfi_hfq,mtm_hfq,mtmma_hfq,obv_hfq,"
    "psy_hfq,psyma_hfq,roc_hfq,maroc_hfq,rsi_hfq_6,rsi_hfq_12,rsi_hfq_24,taq_down_hfq,taq_mid_hfq,"
    "taq_up_hfq,trix_hfq,trma_hfq,vr_hfq,wr_hfq,wr1_hfq,xsii_td1_hfq,xsii_td2_hfq,xsii_td3_hfq,"
    "xsii_td4_hfq,downdays,updays,lowdays,topdays"
)


def tushare_stk_factor_pro() -> str:
    """Tushare's pre-built chart indicators, back-adjusted columns only (see STK_FACTOR_PRO_FIELDS). One call a day,
    ~40 s each, so the whole history is a long job: CN_TUSHARE_DAYS=N takes the newest N missing days."""
    return _tushare_by_date("stk_factor_pro", "stk_factor_pro", fields=STK_FACTOR_PRO_FIELDS, min_rows=100)


def tushare_cyq_perf() -> str:
    """Cost distribution per stock and day: the 5%-95% cost levels, weight_avg and winner_rate (share of holders in
    profit). Starts 2018-01-02 (2017-12-29 and five earlier dates answer with no rows), so `since` starts there."""
    return _tushare_by_date("cyq_perf", "cyq_perf", min_rows=100, since="20180102")


def tushare_stk_nineturn() -> str:
    """TD nine-count signals (up_count, down_count, nine_up_turn, nine_down_turn), daily frequency, by trade_date."""
    return _tushare_by_date("stk_nineturn", "stk_nineturn", min_rows=100)


def factors_zoo_v1() -> str:
    """The factor zoo's set version 1 from the Tushare files (src/tools/china_factors.py); asks no site."""
    from . import china_factors

    return china_factors.build()


# ---- the registry --------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Step:
    name: str
    fn: Callable[[], str]
    writes: str     # under SOPHIE_QUANT_DATA
    replaces: bool  # False: only adds files that are missing


# Canonical job naming: <layer>-<market>-<name>
#   bronze-cn-* : raw external ingestion (immutable files + Bronze _ready/ manifest)
#   silver-cn-* : zero-network validated serving tables (atomic swap + Silver _ready/ manifest)
#   legacy-cn-* : deprecated akshare/Eastmoney/GitHub jobs kept for historical base / non-Tushare leftovers only
JOBS: dict[str, list[Step]] = {
    "bronze-cn-tushare": [
        Step("stock-basic", tushare_stock_basic, "cn_tushare/stock_basic.parquet", True),
        Step("reference", tushare_reference, "cn_tushare/index_weight.parquet", True),
        Step("daily-basic", tushare_daily_basic, "cn_tushare/daily_basic", False),
        Step("stk-limit", tushare_stk_limit, "cn_tushare/stk_limit", False),
        Step("daily-prices", tushare_daily_prices, "cn_tushare/daily", False),
        Step("moneyflow", tushare_moneyflow, "cn_tushare/moneyflow", False),
        Step("margin-detail", tushare_margin_detail, "cn_tushare/margin_detail", False),
        Step("sw-index", tushare_sw_index, "cn_tushare/sw_daily", False),
    ],
    "bronze-cn-tushare-ext": [
        Step("vip-statements", tushare_vip_statements, "cn_tushare/fina_indicator_vip", False),
        Step("report-rc", tushare_report_rc, "cn_tushare/report_rc", False),
        Step("share-float", tushare_share_float, "cn_tushare/share_float", False),
        Step("cb-market", tushare_cb_market, "cn_tushare/cb_basic.parquet", True),
        Step("top-list", tushare_top_list, "cn_tushare/top_list", False),
        Step("stk-factor-pro", tushare_stk_factor_pro, "cn_tushare/stk_factor_pro", False),
        Step("cyq-perf", tushare_cyq_perf, "cn_tushare/cyq_perf", False),
        Step("stk-nineturn", tushare_stk_nineturn, "cn_tushare/stk_nineturn", False),
    ],
    "bronze-cn-hk": [
        Step("hk-cal", tushare_hk_tradecal, "cn_tushare/hk_tradecal.parquet", True),
        Step("hk-daily", tushare_hk_daily, "cn_tushare/hk_daily", False),
    ],
    "bronze-cn-fx": [
        Step("fx", fresh_fx, "cn_paper/fx.parquet", True),
    ],
    "silver-cn-market": [
        Step("daily-manifest", tushare_daily_manifest, "_ready/cn-daily", True),
        Step("qlib", silver_qlib, "cn_paper/qlib", True),
        Step("sectors", silver_sectors, "cn_paper/sectors.parquet", True),
        Step("hk", silver_hk, "cn_paper/h_price", True),
        Step("values", silver_values, "cn_paper/values", False),
    ],
    "silver-cn-factors": [
        Step("zoo-v1", factors_zoo_v1, "cn_factors/zoo_v1_ts/values.parquet", True),
    ],
    "legacy-cn-market": [
        Step("fx", fx, "cn_flows/fx.parquet", True),
        Step("sectors", sectors, "cn_sectors", True),
        Step("owner", owner, "cn_investors/owner.parquet", True),
        Step("investors", investors, "cn_investors", True),
    ],
    "legacy-cn-hk": [
        Step("hk-prices", hk_prices, "cn_flows/h_price", False),
        Step("hk-match", hk_match, "cn_flows/ah_match.parquet", False),
        Step("hk-dividends", hk_dividends, "cn_flows/h_dividend", False),
    ],
    "legacy-cn-flows": [
        Step("company-news", company_news, "cn_flows", False),
        Step("etf-shares", etf_shares, "cn_flows/etf_shanghai", False),
        Step("state-holders", state_holders, "cn_flows/state_holders", False),
    ],
    "legacy-cn-reports": [
        Step("statements", statements, "cn_statements", False),
        Step("report-dates", report_dates, "cn_statements/dates", False),
        Step("audit", audit, "cn_statements/audit_opinion.parquet", True),
        Step("fill", fill, "cn_statements", True),
        Step("dividends", dividends, "cn_flows/a_dividend.parquet", True),
    ],
    "legacy-cn-fresh": [
        Step("prices", fresh_prices, "cn_paper/qlib", True),
        Step("hk", fresh_hk, "cn_paper/h_price", True),
        Step("other", fresh_other, "cn_paper", True),
    ],
}

# Zero-downtime aliases so in-flight backfills/scripts calling the old names keep working until migrated.
LEGACY_ALIASES: dict[str, str] = {
    "china-tushare": "bronze-cn-tushare",
    "china-tushare-factors": "bronze-cn-tushare-ext",
    "china-tushare-hk": "bronze-cn-hk",
    "china-fx": "bronze-cn-fx",
    "china-silver": "silver-cn-market",
    "china-factors": "silver-cn-factors",
    "china-market": "legacy-cn-market",
    "china-hk": "legacy-cn-hk",
    "china-flows": "legacy-cn-flows",
    "china-reports": "legacy-cn-reports",
    "china-fresh": "legacy-cn-fresh",
}


def resolve_job(name: str) -> str:
    return LEGACY_ALIASES.get(name, name)


@contextmanager
def lock(state: Path):
    """One China job at a time: they share sites that limit callers, and folders."""
    state.mkdir(parents=True, exist_ok=True)
    f = state / "running.lock"
    if f.exists() and time.time() - f.stat().st_mtime > LOCK_HOURS * 3600:
        f.unlink(missing_ok=True)
    try:
        fd = os.open(f, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        raise Stop(f"another China job is running (or was killed: then delete {f})") from None
    try:
        os.write(fd, f"{os.getpid()} {datetime.now():%Y-%m-%d %H:%M:%S}".encode())
        os.close(fd)
        yield
    finally:
        f.unlink(missing_ok=True)


def _status(name: str, ok: bool, summary: str) -> dict:
    s = {"ok": ok, "synced_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "summary": summary}
    tmp = STATE / f"{name}.json.tmp"
    tmp.write_text(json.dumps(s, indent=1, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, STATE / f"{name}.json")
    return s


def run_steps(name: str, steps: list[Step]) -> dict:
    """Run steps in order under the lock and write data/china_data/<name>.json. The first failure ends the job: later
    steps may need its files, and mostly ask the same site."""
    try:
        with lock(STATE):
            done = []
            for s in steps:
                say(f"== {s.name}")
                try:
                    done.append(f"{s.name}: {s.fn()}")
                    say(done[-1])
                except Exception as e:  # noqa: BLE001 - every failure must reach the status file
                    why = str(e) if isinstance(e, Stop) else f"{type(e).__name__}: {str(e)[:300]}"
                    return _status(name, False, f"stopped at {s.name}: {why}" + (f" (done before: {'; '.join(done)})" if done else ""))
            return _status(name, True, "; ".join(done))
    except Stop as e:  # the lock: the running job owns the status file
        return {"ok": False, "summary": str(e), "synced_at": ""}


def plan(name: str) -> str:
    """What a run would do, without asking any site or writing anything."""
    canonical = resolve_job(name)
    lines = [f"{name}, in this order (data folder {DATA}):"]
    for s in JOBS[canonical]:
        p = DATA / s.writes
        there = f"last written {datetime.fromtimestamp(p.stat().st_mtime):%Y-%m-%d %H:%M}" if p.exists() else "not there yet"
        what = "replaces files" if s.replaces else "adds only what is missing"
        lines.append(f"- {s.name}: {what} in {s.writes} ({there})")
    return "\n".join(lines)
