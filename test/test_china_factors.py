"""The China factor job (src/tools/china_factors.py) on made-up Tushare files: no network, a temporary folder."""

import numpy as np
import pandas as pd
import pytest

from src.tools import china_data as cd
from src.tools import china_factors as cf

CODES = [f"6000{i:02d}.SH" for i in range(12)]
LOSS, ST, LATE, RESTATED = CODES[0], CODES[1], CODES[2], CODES[3]


@pytest.fixture(autouse=True)
def world(tmp_path, monkeypatch):
    monkeypatch.setattr(cd, "DATA", tmp_path / "data")
    monkeypatch.setattr(cd, "STATE", tmp_path / "state")
    monkeypatch.setattr(cd, "_relay_post", lambda *a, **k: (_ for _ in ()).throw(AssertionError("network")))
    make_files()
    return tmp_path


def make_files():
    t = cd.DATA / "cn_tushare"
    t.mkdir(parents=True)
    days = pd.bdate_range("2005-01-03", "2007-12-31")
    pd.DataFrame({"cal_date": days.strftime("%Y%m%d"), "is_open": 1}).to_parquet(t / "trade_cal.parquet")
    rng = np.random.default_rng(1)
    ix = 1000 * np.cumprod(1 + rng.normal(0, .01, len(days)))
    pd.DataFrame({"ts_code": "000300.SH", "trade_date": days.strftime("%Y%m%d"), "close": ix}).to_parquet(t / "index_daily.parquet")
    w = [{"index_code": "000300.SH", "con_code": c, "trade_date": f"{m:%Y%m%d}", "weight": 1.0}
         for m in pd.date_range("2005-01-01", "2007-12-31", freq="MS") for c in CODES]
    pd.DataFrame(w).to_parquet(t / "index_weight.parquet")
    sw = pd.DataFrame({"ts_code": CODES, "l1_name": ["银行"] * 2 + ["电子"] * 10, "in_date": "20000101", "out_date": None})
    sw.to_parquet(t / "sw_members.parquet")
    pd.DataFrame({"ts_code": [ST], "name": ["*ST 某某"], "start_date": ["20060601"], "end_date": [None], "ann_date": ["20060601"],
                  "change_reason": ["*ST"]}).to_parquet(t / "namechange.parquet")
    close = 10 * np.cumprod(1 + rng.normal(0, .02, (len(days), len(CODES))), axis=0)
    for k, d in enumerate(days):
        s = d.strftime("%Y%m%d")
        for f, df in (("daily", pd.DataFrame({"ts_code": CODES, "close": close[k], "amount": 1e5 * (1 + np.arange(12))})),
                      ("adj_factor", pd.DataFrame({"ts_code": CODES, "adj_factor": 1.0})),
                      ("daily_basic", pd.DataFrame({"ts_code": CODES, "turnover_rate": 1 + np.arange(12) / 4, "pb": 1 + np.arange(12) / 3,
                                                    "ps_ttm": 2 + np.arange(12) / 5, "total_mv": 1e5 * (1 + np.arange(12))}))):
            (t / f).mkdir(exist_ok=True)
            df.to_parquet(t / f / f"{s}.parquet")
    quarters = pd.date_range("2004-03-31", "2007-09-30", freq="QE")
    rows = {"income_vip": [], "balancesheet_vip": [], "cashflow_vip": []}
    for q in quarters:
        for i, c in enumerate(CODES):
            ytd = q.month / 3
            n = q + pd.Timedelta(days=150 if c == LATE else 30)
            profit = (-5 if c == LOSS else 1 + i) * 1e6 * ytd
            base = {"ts_code": c, "end_date": f"{q:%Y%m%d}", "report_type": "1", "ann_date": f"{n:%Y%m%d}", "f_ann_date": f"{n:%Y%m%d}", "update_flag": "0"}
            rows["income_vip"].append(base | {"n_income_attr_p": profit, "total_revenue": 5e7 * ytd, "oper_cost": (3e7 + 1e6 * i) * ytd})
            rows["balancesheet_vip"].append(base | {"total_assets": 2e8, "total_liab": 1e8 + 5e6 * i, "total_hldr_eqy_inc_min_int": 1e8})
            rows["cashflow_vip"].append(base | {"n_cashflow_act": 2e6 * ytd})
            if c == RESTATED:  # a later restatement with a far higher profit: never used
                later = n + pd.Timedelta(days=200)
                rows["income_vip"].append(base | {"ann_date": f"{later:%Y%m%d}", "f_ann_date": f"{later:%Y%m%d}", "update_flag": "1",
                                                  "n_income_attr_p": 1e12, "total_revenue": 5e7 * ytd, "oper_cost": 3e7 * ytd})
    for api, r in rows.items():
        (t / api).mkdir()
        pd.DataFrame(r).to_parquet(t / api / "all.parquet")


def values():
    msg = cf.build()
    return msg, pd.read_parquet(cd.DATA / "cn_factors" / "zoo_v1_ts" / "values.parquet").set_index(["month_end", "ts_code"])


def test_every_factor_and_the_mix_are_written_for_members():
    msg, v = values()
    assert "zoo-v1-ts" in msg and set(cf.FACTORS) <= set(v.columns) and "All" in v.columns
    last = v.xs(pd.Timestamp("2007-12-31"), level=0)
    assert len(last) == 12 and last.member.all()
    assert last.loc[CODES[11], "small"] < last.loc[CODES[4], "small"]  # bigger company, lower size score
    assert (cd.DATA / "cn_factors" / "zoo_v1_ts" / "meta.json").exists()


def test_reports_are_used_as_first_published_and_only_once_published():
    _, v = values()
    a = v.xs(RESTATED, level=1).profit_yield.dropna()
    assert a.max() < 1  # the restated 1e12 profit never appears
    me = pd.DatetimeIndex(["2006-04-28"])
    rep = cf.Reports(CODES, me)
    q = pd.DataFrame(np.arange(len(rep.Q), dtype=float)[:, None].repeat(len(CODES), 1), rep.Q, CODES)  # value = the quarter
    known = rep.newest(q).iloc[0].map(lambda k: rep.Q[int(k)])
    assert known[CODES[5]] == pd.Timestamp("2005-12-31")  # published 2006-01-30
    assert known[LATE] == pd.Timestamp("2005-09-30")  # Q4 2005 came out 2006-05-30: not known on 2006-04-28


def test_losses_rank_low_and_the_screen_removes_loss_makers_and_st():
    _, v = values()
    m = v.xs(pd.Timestamp("2007-06-29"), level=0)
    assert m.loc[LOSS, "profit_yield"] < 0 == m.drop(index=[LOSS]).profit_yield.lt(0).sum()
    assert not m.loc[LOSS, "safe"] and not m.loc[ST, "safe"] and m.loc[ST, "st"]
    assert np.isnan(m.loc[LOSS, "All"]) and np.isnan(m.loc[ST, "All"])
    safe = m[m.safe]
    assert safe.All.notna().all() and safe.All.between(0, 1).all()


def test_banks_get_no_debt_or_margin_factors():
    _, v = values()
    m = v.xs(pd.Timestamp("2007-06-29"), level=0)
    assert m.loc[CODES[0:2], ["low_debt", "gross_profit", "margin_change", "cash_behind_profit"]].isna().all().all()
    assert m.loc[CODES[4], "low_debt"] == pytest.approx(-(1e8 + 5e6 * 4) / 2e8)


def test_missing_inputs_stop_with_what_to_run():
    (cd.DATA / "cn_tushare" / "sw_members.parquet").unlink()
    with pytest.raises(cd.Stop, match="reference"):
        cf.build()


def test_the_catalogue_names_every_factor_once_with_its_definition():
    f = cf.write_catalogue()
    import json
    doc = json.loads(f.read_text(encoding="utf-8"))
    assert [x["name"] for x in doc["factors"]] == cf.FACTORS
    assert all(x["formula"] and x["source"] and x["data"] and x["known"] and x["family"] for x in doc["factors"])
    assert doc["families"] == cf.FAMILIES and "trouble" in doc["rules"]


def test_per_table_publish_date_prevents_fmin_lookahead():
    """Regression test: if income_vip publishes early and balancesheet_vip publishes late, cross-table ratios wait."""
    t = cd.DATA / "cn_tushare"
    target = CODES[6]
    # Push target's balancesheet_vip 2005-12-31 announcement to 2006-05-30 (income stays 2006-01-30).
    bal_p = t / "balancesheet_vip" / "all.parquet"
    bal = pd.read_parquet(bal_p)
    mask = (bal["ts_code"] == target) & (bal["end_date"] == "20051231")
    bal.loc[mask, ["ann_date", "f_ann_date"]] = "20060530"
    bal.to_parquet(bal_p)

    # Also drop cashflow_vip for target 2005-12-31 to prove missing table propagates NaT (never treated as published).
    cfl_p = t / "cashflow_vip" / "all.parquet"
    cfl = pd.read_parquet(cfl_p)
    cfl = cfl[~((cfl["ts_code"] == target) & (cfl["end_date"] == "20051231"))]
    cfl.to_parquet(cfl_p)

    me = pd.DatetimeIndex(["2006-04-28", "2006-06-30"])
    rep = cf.Reports(CODES, me)
    q = pd.DataFrame(np.arange(len(rep.Q), dtype=float)[:, None].repeat(len(CODES), 1), rep.Q, CODES)
    # On 2006-04-28: income 2005Q4 IS visible, balance sheet 2005Q4 is NOT, cashflow 2005Q4 is missing -> falls back to 2005Q3!
    assert rep.Q[int(rep.newest(q, pub=rep.pub_inc).loc["2006-04-28", target])] == pd.Timestamp("2005-12-31")
    assert rep.Q[int(rep.newest(q, pub=rep.pub_bal).loc["2006-04-28", target])] == pd.Timestamp("2005-09-30")
    assert rep.Q[int(rep.newest(q, pub=rep.pub_inc_bal).loc["2006-04-28", target])] == pd.Timestamp("2005-09-30")
    assert rep.Q[int(rep.newest(q, pub=rep.pub).loc["2006-04-28", target])] == pd.Timestamp("2005-09-30")
    # On 2006-06-30: 2006Q1 (published 2006-04-30) is visible for all 3 tables; verify missing 2005Q4 cashflow stays NaT in pub_cfl.
    assert pd.isna(rep.pub_cfl[rep.Q.get_loc("2005-12-31"), CODES.index(target)])
    assert pd.isna(rep.pub[rep.Q.get_loc("2005-12-31"), CODES.index(target)])
    assert rep.Q[int(rep.newest(q, pub=rep.pub_inc_bal).loc["2006-06-30", target])] == pd.Timestamp("2006-03-31")


def test_build_writes_silver_manifest_and_guards_zero_mv():
    db_p = cd.DATA / "cn_tushare" / "daily_basic" / "20071231.parquet"
    db = pd.read_parquet(db_p)
    db.loc[db["ts_code"] == CODES[4], "total_mv"] = 0.0
    db.to_parquet(db_p)

    _, v = values()
    m = v.xs(pd.Timestamp("2007-12-31"), level=0)
    assert pd.isna(m.loc[CODES[4], "profit_yield"]) and pd.isna(m.loc[CODES[4], "cash_yield"])
    from src.tools import etl_manifest as em

    man = em.require_ready(cd.DATA, "cn-factors", "2007-12-31")
    assert man["layer"] == "silver" and man["checks"]["safe_mix_coverage"] is True
