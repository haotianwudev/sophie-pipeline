"""China factors from Tushare: the factor zoo's set version 1 (26 factors in 7 families, and their equal-weight mix) for
CSI 300 and 500 members at every month end, built once here so that research and the paper records read one table.

The definitions are those of the zoo (quant-wiki strategies/china/zoo.py, `FINAL`, frozen at the tag
`china-zoo-v1-paper-start`; marks in SOPHIE's wiki research/china-factor-zoo-simple-test). Differences, on purpose:
- every input is a Tushare file under cn_tushare (china-tushare, china-tushare-factors); no site is asked here;
- company reports **as first published:** for each company and quarter only the first version is used, known from its
  first announcement (`f_ann_date`); restatements are never used (the second opinion's main point, step 8). The zoo
  moved a quarter published more than 125 days late to its legal deadline, because Eastmoney dated some reprints; a
  first announcement is a true date, so here a late report counts only from the day it came out;
- profit and cash yield from the reports (TTM profit, TTM operating cash flow over market value), not from P/E:
  Tushare leaves the P/E of a loss-maker empty, which would lose the bottom of the factor;
- members from `index_weight` month by month, sectors from Shenwan 2021 (`sw_members`), ST from `namechange`.
A factor is known at the close of the month end; the paper rule buys at the next close.

    build() -> str    writes cn_factors/zoo_v1_ts/values.parquet (month_end, ts_code) and meta.json
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from . import china_data as cd

VERSION = "zoo-v1-ts"
FAMILIES = {  # set version 1 (zoo.py FINAL)
    "Value": ["profit_yield", "book_yield", "sales_yield", "cash_yield", "sector_value"],
    "Quality": ["roe", "gross_profit", "cash_behind_profit", "low_debt", "steady_profit"],
    "Improvement": ["roe_change", "surprise", "sales_growth", "margin_change"],
    "Past price": ["reversal", "momentum_12", "near_high"],
    "Low risk": ["calm", "low_beta", "no_jump", "own_risk"],
    "Trading": ["low_turnover", "drying_up", "illiquid", "even_turnover"],
    "Size": ["small"],
}
FACTORS = [f for v in FAMILIES.values() for f in v]
PRICE_DATA = "daily close x adj_factor (cn_tushare/daily, adj_factor)"
REPORTS = "income_vip, balancesheet_vip, cashflow_vip, as first published"
AT_CLOSE = "the close of the month end"
AT_REPORT = "each quarter from its first announcement (f_ann_date), the newest within 200 days"
# One entry per factor: (formula, source paper, the Tushare data it reads, when a value is known). The formulas are the
# quant wiki's (synthesis/china-stock-research-factors, "The factor set, version 1"); * = no value for banks, brokers and
# insurers. High values are bought. This is what the viewer's factor library shows (catalogue.json beside the values).
CATALOGUE = {
    "profit_yield": ("four-quarter profit to market value (1 / PE), losses kept as negative", "Basu 1977", f"{REPORTS}; daily_basic total_mv", AT_REPORT),
    "book_yield": ("book to price (1 / PB), positive book only", "Fama and French 1992", "daily_basic pb", AT_CLOSE),
    "sales_yield": ("sales to price (1 / PS, four quarters)", "Barbee, Mukherji and Raines 1996", "daily_basic ps_ttm", AT_CLOSE),
    "cash_yield": ("four-quarter operating cash flow to market value (1 / PCF)", "Lakonishok, Shleifer and Vishny 1994", f"{REPORTS}; daily_basic total_mv", AT_REPORT),
    "sector_value": ("book to price minus the average of its Shenwan level-1 sector (sectors of five or more members)", "Asness, Porter and Stevens 2000", "daily_basic pb; sw_members", AT_CLOSE),
    "roe": ("four-quarter profit / equity", "Hou, Xue and Zhang 2015", REPORTS, AT_REPORT),
    "gross_profit": ("four-quarter sales minus costs / assets *", "Novy-Marx 2013", REPORTS, AT_REPORT),
    "cash_behind_profit": ("(four-quarter operating cash - profit) / equity *", "Sloan 1996; Hribar and Collins 2002", REPORTS, AT_REPORT),
    "low_debt": ("minus (debts / assets) *", "Fama and French 1992 (book leverage)", REPORTS, AT_REPORT),
    "steady_profit": ("minus the spread of the last 8 single quarters' profit / equity", "Francis and others 2004", REPORTS, AT_REPORT),
    "roe_change": ("return on equity minus a year ago", "Hou, Qiao and Zhang 2024", REPORTS, AT_REPORT),
    "surprise": ("single-quarter profit minus the same quarter a year ago, over the spread of that change in 8 quarters", "Foster, Olsen and Shevlin 1984", REPORTS, AT_REPORT),
    "sales_growth": ("sales of the last single quarter / the same quarter a year ago - 1", "Hou, Qiao and Zhang 2024", REPORTS, AT_REPORT),
    "margin_change": ("gross margin minus a year ago *", "Abarbanell and Bushee 1998", REPORTS, AT_REPORT),
    "reversal": ("minus the past 21 days' return", "Jegadeesh 1990", PRICE_DATA, AT_CLOSE),
    "momentum_12": ("return over 250 days, without the last 21", "Jegadeesh and Titman 1993", PRICE_DATA, AT_CLOSE),
    "near_high": ("price / highest close of 250 days", "George and Hwang 2004", PRICE_DATA, AT_CLOSE),
    "calm": ("minus daily swings over 60 days", "Ang and others 2006", PRICE_DATA, AT_CLOSE),
    "low_beta": ("minus beta to the CSI 300 over 250 days", "Frazzini and Pedersen 2014", f"{PRICE_DATA}; index_daily 000300.SH", AT_CLOSE),
    "no_jump": ("minus the largest daily gain of 21 days", "Bali, Cakici and Whitelaw 2011", PRICE_DATA, AT_CLOSE),
    "own_risk": ("minus daily swings not explained by the market, 250 days", "Ang and others 2006; Ali and others 2003", f"{PRICE_DATA}; index_daily 000300.SH", AT_CLOSE),
    "low_turnover": ("minus average turnover of 20 days", "Datar, Naik and Radcliffe 1998", "daily_basic turnover_rate", AT_CLOSE),
    "drying_up": ("minus turnover of 20 days / 250 days", "Liu, Stambaugh and Yuan 2019", "daily_basic turnover_rate", AT_CLOSE),
    "illiquid": ("average of size of daily move / money traded, 20 days", "Amihud 2002", "daily amount; daily close x adj_factor", AT_CLOSE),
    "even_turnover": ("minus spread of turnover / its average, 250 days", "Chordia, Subrahmanyam and Anshuman 2001", "daily_basic turnover_rate", AT_CLOSE),
    "small": ("minus log of traded market value (money traded / turnover)", "Banz 1981; China: Liu, Stambaugh and Yuan 2019", "daily amount; daily_basic turnover_rate", AT_CLOSE),
}
assert set(CATALOGUE) == set(FACTORS)
FIN_SECTORS = ("银行", "非银金融")  # banks, brokers and insurers: no gross margin, cash or debt factors, as the zoo
# The first month end the table reports. CN_FACTORS_START=YYYY-MM-DD narrows it: the Tushare folders hold daily_basic
# (the value, turnover and size factors) only from 2015-01-05, so a later start reports those factors full instead of
# empty for the years the files do not cover.
START = os.environ.get("CN_FACTORS_START", "2005-01-01")
# The day files are read from two years earlier, so the longest rolling window (250 days: beta, momentum, turnover) is
# warm by the first month end reported.
READ_FROM = f"{int(START[:4]) - 2}{START[4:]}"


def ts_dir() -> Path:
    return cd.DATA / "cn_tushare"


def out_dir() -> Path:
    return cd.DATA / "cn_factors" / "zoo_v1_ts"


# ---- inputs ---------------------------------------------------------------------------------------------------------

def daily(folder: str, cols: list[str], codes: list[str] | None = None, start: str | None = None) -> dict[str, pd.DataFrame]:
    """One wide table (trading days x ts_code) per column, from the day files of cn_tushare/<folder>."""
    files = sorted(p for p in (ts_dir() / folder).glob("*.parquet") if p.stem >= (start or READ_FROM).replace("-", ""))
    if not files:
        raise cd.Stop(f"no day files in cn_tushare/{folder}: run bronze-cn-tushare first")
    parts = []
    for p in files:
        d = pd.read_parquet(p, columns=["ts_code", *cols])
        if codes is not None:
            d = d[d.ts_code.isin(codes)]
        d.insert(0, "date", pd.Timestamp(p.stem))
        parts.append(d)
    d = pd.concat(parts, ignore_index=True).drop_duplicates(["date", "ts_code"], keep="last")
    return {c: d.pivot(index="date", columns="ts_code", values=c).astype(float) for c in cols}


def month_ends(cal: pd.DataFrame, last: pd.Timestamp) -> pd.DatetimeIndex:
    """The last open SSE day of each month, up to `last` (the newest day on disk)."""
    open_ = pd.DatetimeIndex(sorted(pd.to_datetime(cal.loc[cal.is_open.astype(int) == 1, "cal_date"].astype(str))))
    s = pd.Series(open_, open_)
    ends = pd.DatetimeIndex(s.groupby(open_.to_period("M")).max().to_numpy())
    return ends[(ends >= pd.Timestamp(START)) & (ends <= last)]


def members(w: pd.DataFrame, me: pd.DatetimeIndex) -> pd.DataFrame:
    """In CSI 300 or 500 at each month end: the newest `index_weight` list of each index not after that day."""
    w = w.assign(d=pd.to_datetime(w.trade_date.astype(str)))
    out = pd.DataFrame(False, index=me, columns=sorted(w.con_code.unique()))
    for _, g in w.groupby("index_code"):
        lists = {d: set(x.con_code) for d, x in g.groupby("d")}
        dates = pd.DatetimeIndex(sorted(lists))
        for m in me:
            k = dates.searchsorted(m, side="right") - 1
            if k >= 0 and (m - dates[k]).days <= 62:  # a list older than two months is not used
                out.loc[m, list(lists[dates[k]])] = True
    return out


def sectors(sw: pd.DataFrame, me: pd.DatetimeIndex, codes: list[str]) -> pd.DataFrame:
    """Shenwan 2021 level-1 sector name of each stock at each month end, from the membership dates."""
    day = lambda x: pd.to_datetime(x.astype("string"), format="%Y%m%d", errors="coerce")
    sw = sw.assign(a=day(sw.in_date), b=day(sw.out_date).fillna(pd.Timestamp.max))
    out = pd.DataFrame(None, index=me, columns=codes, dtype=object)
    for r in sw[sw.ts_code.isin(codes)].itertuples(index=False):
        out.loc[(me >= r.a) & (me < r.b), r.ts_code] = r.l1_name
    return out


def st_flags(names: pd.DataFrame, me: pd.DatetimeIndex, codes: list[str]) -> pd.DataFrame:
    """Under ST (*ST, ST, SST, S*ST) at each month end, from the company names and their dates."""
    n = names[names.ts_code.isin(codes) & names.name.str.contains("ST", na=False)]
    a = pd.to_datetime(n.start_date.astype("string"), format="%Y%m%d", errors="coerce")
    b = pd.to_datetime(n.end_date.astype("string"), format="%Y%m%d", errors="coerce").fillna(pd.Timestamp.max)
    out = pd.DataFrame(False, index=me, columns=codes)
    for code, x, y in zip(n.ts_code, a, b):
        if pd.notna(x):
            out.loc[(me >= x) & (me <= y), code] = True
    return out


def first_published(api: str, cols: list[str], codes: list[str]) -> pd.DataFrame:
    """Consolidated reports (report_type 1), the first version of each company and quarter, with its first announcement."""
    files = sorted((ts_dir() / api).glob("*.parquet"))
    if not files:
        raise cd.Stop(f"no quarterly files in cn_tushare/{api}: run bronze-cn-tushare-ext first")
    d = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    rt = d.report_type.astype(str).str.split(".").str[0]
    d = d[d.ts_code.isin(codes) & (rt == "1")]
    d = d.assign(q=pd.to_datetime(d.end_date.astype(str)),
                 n=pd.to_datetime(d.f_ann_date.fillna(d.ann_date).astype(str), errors="coerce"),
                 u=pd.to_numeric(d.get("update_flag", 0), errors="coerce").fillna(0))
    d = d.dropna(subset=["n"]).sort_values(["n", "u"]).drop_duplicates(["ts_code", "q"])
    return d[["ts_code", "q", "n", *cols]]


class Reports:
    """The zoo's report arithmetic (ah2_screen.py) on first-published Tushare reports.

    Tracks per-table announcement dates (`pub_inc`, `pub_bal`, `pub_cfl`) and propagates NaT with `np.maximum`
    (never `np.fmin`, which leaked unpublished tables up to 2,282 days early when filing dates differed across tables).
    """

    def __init__(self, codes: list[str], me: pd.DatetimeIndex):
        inc = first_published("income_vip", ["n_income_attr_p", "total_revenue", "oper_cost"], codes)
        bal = first_published("balancesheet_vip", ["total_assets", "total_liab", "total_hldr_eqy_inc_min_int"], codes)
        cfl = first_published("cashflow_vip", ["n_cashflow_act"], codes)
        last = min(x.q.max() for x in (inc, bal, cfl))  # a quarter counts once all three tables have it
        self.Q = pd.date_range(min(x.q.min() for x in (inc, bal, cfl)), last, freq="QE")
        self.me, self.codes = me, codes
        wide = lambda d, c: d.pivot(index="q", columns="ts_code", values=c).reindex(index=self.Q, columns=codes)
        self.W = {c: wide(d, c).astype(float) for d, cs in ((inc, ["n_income_attr_p", "total_revenue", "oper_cost"]),
                                                             (bal, ["total_assets", "total_liab", "total_hldr_eqy_inc_min_int"]),
                                                             (cfl, ["n_cashflow_act"])) for c in cs}
        self.pub_inc = wide(inc, "n").apply(pd.to_datetime).to_numpy("datetime64[ns]")
        self.pub_bal = wide(bal, "n").apply(pd.to_datetime).to_numpy("datetime64[ns]")
        self.pub_cfl = wide(cfl, "n").apply(pd.to_datetime).to_numpy("datetime64[ns]")
        self.pub_inc_bal = np.maximum(self.pub_inc, self.pub_bal)
        self.pub = np.maximum(self.pub_inc_bal, self.pub_cfl)  # NaT if any of the 3 statements is missing/unpublished
        self.dec = np.repeat(np.array(self.Q.month == 12)[:, None], len(codes), axis=1)

    def ttm(self, x: pd.DataFrame) -> pd.DataFrame:
        ann = x.where(self.dec).ffill(limit=3)
        return x.where(self.dec, x + ann.shift() - x.shift(4))

    def newest(self, v: pd.DataFrame, age: int = 200, pub: np.ndarray | None = None) -> pd.DataFrame:
        """The newest published value at each month end, not older than `age` days after publication."""
        p = self.pub if pub is None else pub
        a, have = v.to_numpy(float), v.notna().to_numpy()
        out = np.full((len(self.me), len(self.codes)), np.nan)
        for i, d in enumerate(self.me.to_numpy("datetime64[ns]")):
            ok = have & (p < d) & (d - p <= np.timedelta64(age, "D"))
            k = len(self.Q) - 1 - ok[::-1].argmax(0)
            out[i] = np.where(ok.any(0), a[k, np.arange(a.shape[1])], np.nan)
        return pd.DataFrame(out, self.me, self.codes)


# ---- the factors ------------------------------------------------------------------------------------------------------

def price_factors(px, amt, turn, pb, ps, ix, me, U, sec) -> dict[str, pd.DataFrame]:
    """As zoo.price_factors, on Tushare prices (back-adjusted close), turnover and valuations; the month-end value."""
    r = px.ffill(limit=250).pct_change(fill_method=None).where(px.notna())
    m = ix.reindex(px.index).pct_change(fill_method=None)
    up = (1 + r.fillna(0)).cumprod().where(px.notna())
    vm = m.rolling(250, min_periods=180).var()
    beta = r.rolling(250, min_periods=180).cov(m).div(vm, axis=0)
    own = (r.rolling(250, min_periods=180).var() - (beta ** 2).mul(vm, axis=0)).clip(lower=0) ** .5
    roll = lambda x, n: x.rolling(n, min_periods=n // 2)
    at = lambda x: x.reindex(me)
    amt, turn = amt.where(amt > 0), turn.where(turn > 0)
    bp = (1 / pb.where(pb > 0)).reindex(me).where(U)
    s = pd.DataFrame({"b": bp.stack(), "sec": sec.where(U).stack()}).dropna()
    g = s.groupby([s.index.get_level_values(0), "sec"]).b
    sv = (s.b - g.transform("mean"))[g.transform("count") >= 5].unstack().reindex(index=me, columns=px.columns)
    return {"book_yield": bp, "sales_yield": at(1 / ps.where(ps > 0)), "sector_value": sv,
            "reversal": -at(up / up.shift(21) - 1), "momentum_12": at(up.shift(21) / up.shift(250) - 1),
            "near_high": at(up / up.rolling(250, min_periods=180).max()),
            "calm": -at(r.rolling(60, min_periods=40).std()), "low_beta": -at(beta), "no_jump": -at(r.rolling(21, min_periods=10).max()), "own_risk": -at(own),
            "low_turnover": -at(roll(turn, 20).mean()), "drying_up": -at(roll(turn, 20).mean() / roll(turn, 250).mean()),
            "illiquid": at(roll(r.abs() / amt, 20).mean()), "even_turnover": -at(roll(turn, 250).std() / roll(turn, 250).mean()),
            "small": -at(np.log((amt / turn * 100).ffill(limit=20)))}


def report_factors(rep: Reports, mv: pd.DataFrame, fin: pd.DataFrame) -> tuple[dict[str, pd.DataFrame], dict[str, pd.DataFrame]]:
    """As zoo.report_factors, and the two yields from reports; also the screen's inputs (newest year, four quarters, equity)."""
    W = rep.W
    sales, costs, assets, debts = W["total_revenue"], W["oper_cost"], W["total_assets"].where(W["total_assets"] > 0), W["total_liab"]
    profit, eq = W["n_income_attr_p"], W["total_hldr_eqy_inc_min_int"]
    equity = eq.where(eq > 0)
    year, cash = rep.ttm(profit), rep.ttm(W["n_cashflow_act"])
    q1 = pd.Series(rep.Q.month == 3, rep.Q)
    single = profit.where(q1, profit - profit.shift(1), axis=0)
    quarter = sales.where(q1, sales - sales.shift(1), axis=0)
    gm = 1 - rep.ttm(costs) / rep.ttm(sales).where(lambda x: x > 0)
    roe = year / equity
    step = single - single.shift(4)
    raw_factors = {
        "roe": (roe, rep.pub_inc_bal),
        "cash_behind_profit": ((cash - year) / equity, rep.pub),
        "low_debt": (-debts / assets, rep.pub_bal),
        "steady_profit": (-(single.div(equity)).rolling(8, min_periods=6).std(), rep.pub_inc_bal),
        "roe_change": (roe - roe.shift(4), rep.pub_inc_bal),
        "margin_change": (gm - gm.shift(4), rep.pub_inc),
        "gross_profit": (rep.ttm(sales - costs) / assets, rep.pub_inc_bal),
        "sales_growth": (quarter / quarter.shift(4).where(lambda z: z > 0) - 1, rep.pub_inc),
        "surprise": (step / step.rolling(8, min_periods=6).std().where(lambda z: z > 0), rep.pub_inc),
    }
    x = {k: rep.newest(z.replace([np.inf, -np.inf], np.nan), pub=p) for k, (z, p) in raw_factors.items()}
    x = {k: z.where(~fin) if k in ("cash_behind_profit", "gross_profit", "low_debt", "margin_change") else z for k, z in x.items()}
    value = (mv.where(mv > 0) * 1e4).reindex(index=rep.me, columns=rep.codes)  # total_mv is in 10,000 yuan
    x["profit_yield"] = rep.newest(year, pub=rep.pub_inc) / value
    x["cash_yield"] = rep.newest(cash, pub=rep.pub_cfl) / value
    screen = {"year": rep.newest(profit.where(rep.dec), 400, pub=rep.pub_inc),
              "four": rep.newest(year, pub=rep.pub_inc),
              "equity": rep.newest(eq, pub=rep.pub_bal)}
    return x, screen


def mix(v: dict[str, pd.DataFrame], safe: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """zoo.values: each factor ranked among the safe members; a family is the mean of its ranks (at least half of them),
    ranked again; All is the mean of the seven family ranks (at least four)."""
    rank = {k: v[k].where(safe).rank(axis=1, pct=True) for k in FACTORS}

    def mean(names, src, need):
        a = np.stack([src[k].to_numpy(float) for k in names])
        n = np.isfinite(a).sum(0)
        return pd.DataFrame(np.where(n >= need, np.nansum(a, 0) / np.maximum(n, 1), np.nan), safe.index, safe.columns)

    fam = {f: mean(n, rank, -(-len(n) // 2)) for f, n in FAMILIES.items() if f != "Size"}
    again = {f: x.rank(axis=1, pct=True) for f, x in fam.items()} | {"Size": rank["small"]}
    return {f"family_{k.lower().replace(' ', '_')}": x for k, x in fam.items()} | {"All": mean(list(again), again, 4)}


def write_catalogue() -> Path:
    """catalogue.json beside the values: each factor's family, formula, source, data and when it is known, and the rules of
    the families, the mix and the screen. Needs no data, so it can be written before any build."""
    fam = {f: k for k, v in FAMILIES.items() for f in v}
    doc = {"version": VERSION, "factors": [{"name": f, "family": fam[f], "formula": c[0], "source": c[1], "data": c[2], "known": c[3]}
                                           for f, c in CATALOGUE.items()],
           "families": FAMILIES,
           "rules": {"rank": "each factor ranked among the safe members of the month (CSI 300 and 500, trouble screen passed); high is bought",
                     "family": "the mean of its factors' ranks, at least half of them present, ranked again",
                     "All": "the mean of the six family ranks and size, at least four present",
                     "trouble": "a loss in the newest full year and over the newest four quarters; or under ST; or equity below zero; or no trade in 20 days"}}
    o = out_dir()
    o.mkdir(parents=True, exist_ok=True)
    f = o / "catalogue.json"
    tmp = o / "catalogue.json.tmp"
    tmp.write_text(json.dumps(doc, indent=1, ensure_ascii=False), encoding="utf-8")
    tmp.replace(f)
    return f


def build() -> str:
    t = ts_dir()
    need = [t / f"{f}.parquet" for f in ("trade_cal", "index_daily", "index_weight", "sw_members", "namechange")]
    if missing := [p.name for p in need if not p.exists()]:
        raise cd.Stop(f"missing {', '.join(missing)} in cn_tushare: run bronze-cn-tushare --step reference first")
    cal, idx, w, sw, names = (pd.read_parquet(p) for p in need)
    codes = sorted(w.con_code.unique())  # every stock ever in CSI 300 or 500
    d = daily("daily", ["close", "amount"], codes)
    p, amt = d["close"], d["amount"] * 1000  # amount in thousand yuan
    adj = daily("adj_factor", ["adj_factor"], codes)["adj_factor"]
    b = daily("daily_basic", ["turnover_rate", "pb", "ps_ttm", "total_mv"], codes)
    days = p.index
    me = month_ends(cal, days[-1])
    codes = [c for c in codes if c in p.columns]
    p, adj, amt = (x.reindex(index=days, columns=codes) for x in (p, adj, amt))
    turn, pb, ps, mv = (b[c].reindex(index=days, columns=codes) for c in ("turnover_rate", "pb", "ps_ttm", "total_mv"))
    px = p * adj.ffill()
    ix = idx[idx.ts_code == "000300.SH"].assign(d=lambda x: pd.to_datetime(x.trade_date.astype(str))).set_index("d").close.sort_index()
    U = members(w, me).reindex(columns=codes, fill_value=False) & px.reindex(me).notna()
    sec = sectors(sw, me, codes)
    fin = sec.isin(FIN_SECTORS)
    rep = Reports(codes, me)
    v = price_factors(px, amt, turn, pb, ps, ix, me, U, sec)
    rf, sc = report_factors(rep, mv.reindex(me), fin)
    v |= rf
    idle = px.notna().rolling(20, min_periods=1).sum().reindex(me).eq(0)
    st = st_flags(names, me, codes)
    trouble = (sc["year"].lt(0) & sc["four"].lt(0)) | st | sc["equity"].lt(0) | idle  # zoo: trouble2 | never
    safe = U & ~trouble
    v = {k: v[k].reindex(index=me, columns=codes).where(U) for k in FACTORS}
    v |= mix(v, safe)
    cols = {"member": U, "safe": safe, "st": st & U, "sector": sec.where(U)} | v
    out = pd.concat({k: x.stack(future_stack=True) for k, x in cols.items()}, axis=1)
    out.index.names = ["month_end", "ts_code"]
    out = out[out.member.astype(bool)]
    out["member"], out["safe"], out["st"] = out.member.astype(bool), out.safe.astype(bool), out.st.astype(bool)
    o = out_dir()
    cd.replace(out.reset_index(), o / "values.parquet")
    cover = {k: round(float(out.loc[out.safe, k].notna().mean()), 4) for k in [*FACTORS, "All"]}
    meta = {"version": VERSION, "built": datetime.now(timezone.utc).isoformat(timespec="seconds"), "first": f"{me[0]:%Y-%m-%d}",
            "last": f"{me[-1]:%Y-%m-%d}", "month_ends": len(me), "stocks": len(codes), "reports_to": f"{rep.Q[-1]:%Y-%m-%d}",
            "coverage_of_safe_members": cover, "families": FAMILIES}
    write_catalogue()
    tmp = o / "meta.json.tmp"
    tmp.write_text(json.dumps(meta, indent=1, ensure_ascii=False), encoding="utf-8")
    tmp.replace(o / "meta.json")
    from . import etl_manifest as em

    asof = os.environ.get("CN_ASOF", "").strip() or f"{me[-1]:%Y-%m-%d}"
    em.write_manifest(
        cd.DATA,
        dataset="cn-factors",
        layer="silver",
        asof=asof,
        source="cn_tushare/{daily,adj_factor,daily_basic,*_vip,index_daily,index_weight,sw_members,namechange}",
        artifacts=[{"path": o / "values.parquet", "rows": len(out)}, {"path": o / "meta.json"}, {"path": o / "catalogue.json"}],
        checks={
            "has_rows": len(out) > 0,
            "all_factors_present": set(FACTORS) <= set(out.columns),
            "safe_mix_coverage": cover.get("All", 0.0) >= 0.8 if len(codes) >= 100 else cover.get("All", 0.0) > 0.0,
        },
        meta={"version": VERSION, "month_ends": len(me), "last": f"{me[-1]:%Y-%m-%d}", "reports_to": f"{rep.Q[-1]:%Y-%m-%d}"},
    )
    weak = [k for k, c in cover.items() if c < .8]
    return (f"{VERSION}: {len(me)} month ends {me[0]:%Y-%m} to {me[-1]:%Y-%m-%d}, {int(out.member.sum())} member-months, "
            f"{int(out.safe.sum())} safe; reports to {rep.Q[-1]:%Y-%m-%d}" + (f"; below 80% of safe members: {', '.join(weak)}" if weak else ""))
