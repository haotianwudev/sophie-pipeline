"""Probe every Tushare Pro API name we know through the XunXiaoTong relay: one small call each (rows, columns, or the error).
Writes docs/tushare_probe_<date>.json (a rerun the same day only redoes what did not answer). Read-only; paced by ts() (<= 18 calls a minute).
The dates below (D, Q) are those of the 2026-12-31 probe: set them to a recent trading day and quarter before a new one.
Run: uv run --project F:/workspace/sophie-pipeline python china-data/tushare_probe.py"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from tools.china_data import Stop, ts  # noqa: E402

D, Q, S, M = "20261231", "20260930", "600519.SH", "202611"
DAY = {"trade_date": D}
STK = {"ts_code": S}
RNG = {"ts_code": S, "start_date": "20261201", "end_date": D}
PER = {"period": Q}

# (category, api, params tried in order until rows come back)
APIS = [
    ("Basics", "stock_basic", [{}]), ("Basics", "trade_cal", [{"exchange": "SSE", "start_date": "20261201", "end_date": D}]),
    ("Basics", "namechange", [STK]), ("Basics", "hs_const", [{"hs_type": "SH"}]), ("Basics", "stock_company", [STK]),
    ("Basics", "stk_managers", [STK]), ("Basics", "stk_rewards", [STK]), ("Basics", "new_share", [{"start_date": "20261101", "end_date": D}]),
    ("Basics", "bak_basic", [DAY]), ("Basics", "stock_st", [DAY]), ("Basics", "stk_premarket", [DAY]), ("Basics", "bse_mapping", [{}]),
    ("Daily prices", "daily", [DAY]), ("Daily prices", "weekly", [{"trade_date": "20261225"}]), ("Daily prices", "monthly", [{"trade_date": "20261130"}]),
    ("Daily prices", "adj_factor", [DAY]), ("Daily prices", "daily_basic", [DAY]), ("Daily prices", "stk_limit", [DAY]),
    ("Daily prices", "suspend_d", [DAY]), ("Daily prices", "bak_daily", [DAY]), ("Daily prices", "stk_weekly_monthly", [{"trade_date": "20261225", "freq": "week"}]),
    ("Daily prices", "stk_mins", [{"ts_code": S, "freq": "60min", "start_date": "2026-12-31 09:00:00", "end_date": "2026-12-31 15:00:00"}]),
    ("Daily prices", "stk_auction_o", [DAY]), ("Daily prices", "stk_auction_c", [DAY]),
    ("Financials", "income", [{**STK, **PER}]), ("Financials", "income_vip", [PER]), ("Financials", "balancesheet_vip", [PER]),
    ("Financials", "cashflow_vip", [PER]), ("Financials", "fina_indicator_vip", [PER]), ("Financials", "forecast_vip", [PER]),
    ("Financials", "express_vip", [PER]), ("Financials", "dividend", [STK]), ("Financials", "fina_audit", [{**STK, "period": "20251231"}]),
    ("Financials", "fina_mainbz_vip", [{"period": "20251231"}]), ("Financials", "disclosure_date", [{"end_date": "20251231"}]),
    ("Holders and events", "top10_holders", [STK]), ("Holders and events", "top10_floatholders", [STK]),
    ("Holders and events", "pledge_stat", [{"end_date": "20261225"}, STK]), ("Holders and events", "pledge_detail", [STK]),
    ("Holders and events", "repurchase", [{"ann_date": "20261230"}, {"start_date": "20261201", "end_date": D}]),
    ("Holders and events", "share_float", [{"ann_date": "20261230"}, STK]), ("Holders and events", "block_trade", [DAY]),
    ("Holders and events", "stk_holdernumber", [STK]), ("Holders and events", "stk_holdertrade", [{"ann_date": "20261230"}, STK]),
    ("Holders and events", "stk_surv", [STK]), ("Holders and events", "report_rc", [{"report_date": "20261230"}, STK]),
    ("Holders and events", "broker_recommend", [{"month": M}]), ("Holders and events", "concept", [{}]), ("Holders and events", "concept_detail", [STK]),
    ("Pre-built signals", "stk_factor", [DAY]), ("Pre-built signals", "stk_factor_pro", [DAY]), ("Pre-built signals", "cyq_perf", [DAY]),
    ("Pre-built signals", "cyq_chips", [{"ts_code": S, "trade_date": D}]), ("Pre-built signals", "stk_nineturn", [DAY, STK]),
    ("Pre-built signals", "stk_ah_comparison", [DAY]), ("Pre-built signals", "idx_factor_pro", [DAY]), ("Pre-built signals", "fund_factor_pro", [DAY]),
    ("Money flow and margin", "moneyflow", [DAY]), ("Money flow and margin", "moneyflow_ths", [DAY]), ("Money flow and margin", "moneyflow_dc", [DAY]),
    ("Money flow and margin", "moneyflow_ind_ths", [DAY]), ("Money flow and margin", "moneyflow_ind_dc", [DAY]), ("Money flow and margin", "moneyflow_mkt_dc", [DAY]),
    ("Money flow and margin", "moneyflow_hsgt", [DAY]), ("Money flow and margin", "hsgt_top10", [DAY]), ("Money flow and margin", "ggt_top10", [DAY]),
    ("Money flow and margin", "ggt_daily", [DAY]), ("Money flow and margin", "hk_hold", [DAY]), ("Money flow and margin", "ccass_hold", [DAY]),
    ("Money flow and margin", "margin", [DAY]), ("Money flow and margin", "margin_detail", [DAY]), ("Money flow and margin", "margin_secs", [DAY]),
    ("Money flow and margin", "slb_len", [DAY]),
    ("Limit-up and hot lists", "limit_list_d", [DAY]), ("Limit-up and hot lists", "limit_step", [DAY]), ("Limit-up and hot lists", "limit_cpt_list", [DAY]),
    ("Limit-up and hot lists", "top_list", [DAY]), ("Limit-up and hot lists", "top_inst", [DAY]), ("Limit-up and hot lists", "kpl_list", [DAY]),
    ("Limit-up and hot lists", "hm_list", [{}]), ("Limit-up and hot lists", "hm_detail", [DAY]), ("Limit-up and hot lists", "ths_hot", [DAY]),
    ("Limit-up and hot lists", "dc_hot", [DAY]),
    ("Indexes and sectors", "index_basic", [{"market": "CSI"}]), ("Indexes and sectors", "index_daily", [{"ts_code": "000300.SH", "start_date": "20261201", "end_date": D}]),
    ("Indexes and sectors", "index_weight", [{"index_code": "000300.SH", "start_date": "20261201", "end_date": D}]),
    ("Indexes and sectors", "index_dailybasic", [DAY]), ("Indexes and sectors", "index_classify", [{"src": "SW2021"}]),
    ("Indexes and sectors", "index_member_all", [STK]), ("Indexes and sectors", "sw_daily", [DAY]), ("Indexes and sectors", "ci_index_member", [STK]),
    ("Indexes and sectors", "ci_daily", [DAY]), ("Indexes and sectors", "ths_index", [{}]), ("Indexes and sectors", "ths_daily", [DAY]),
    ("Indexes and sectors", "ths_member", [{"ts_code": "885806.TI"}]), ("Indexes and sectors", "dc_index", [DAY]), ("Indexes and sectors", "dc_member", [DAY]),
    ("Indexes and sectors", "index_global", [DAY]), ("Indexes and sectors", "daily_info", [DAY]), ("Indexes and sectors", "sz_daily_info", [DAY]),
    ("Funds", "fund_basic", [{"market": "E"}]), ("Funds", "fund_nav", [{"nav_date": "20261230"}]), ("Funds", "fund_daily", [DAY]),
    ("Funds", "fund_adj", [DAY]), ("Funds", "fund_share", [{"trade_date": "20261230"}, {"ts_code": "510300.SH"}]), ("Funds", "fund_portfolio", [{"ts_code": "110011.OF"}]),
    ("Funds", "fund_manager", [{"ts_code": "110011.OF"}]), ("Funds", "fund_div", [{"ts_code": "510300.SH"}]), ("Funds", "etf_basic", [{}]),
    ("Futures and options", "fut_basic", [{"exchange": "CFFEX"}]), ("Futures and options", "fut_daily", [DAY]), ("Futures and options", "fut_holding", [DAY]),
    ("Futures and options", "fut_wsr", [DAY]), ("Futures and options", "fut_settle", [DAY]), ("Futures and options", "fut_mapping", [DAY]),
    ("Futures and options", "opt_basic", [{"exchange": "SSE"}]), ("Futures and options", "opt_daily", [DAY]),
    ("Bonds and rates", "cb_basic", [{}]), ("Bonds and rates", "cb_daily", [DAY]), ("Bonds and rates", "cb_issue", [{"ann_date": "20261230"}, {}]),
    ("Bonds and rates", "cb_call", [{}]), ("Bonds and rates", "cb_share", [{"ts_code": "113052.SH"}]), ("Bonds and rates", "repo_daily", [DAY]),
    ("Bonds and rates", "yc_cb", [{"ts_code": "1001.CB", "trade_date": "20261230"}]), ("Bonds and rates", "shibor", [{"start_date": "20261201", "end_date": D}]),
    ("Bonds and rates", "shibor_lpr", [{"start_date": "20261101", "end_date": D}]), ("Bonds and rates", "hibor", [{"start_date": "20261201", "end_date": D}]),
    ("Bonds and rates", "eco_cal", [{"date": "20261231"}]),
    ("Hong Kong, US, FX", "hk_basic", [{}]), ("Hong Kong, US, FX", "hk_daily", [DAY]), ("Hong Kong, US, FX", "hk_tradecal", [{"start_date": "20261201", "end_date": D}]),
    ("Hong Kong, US, FX", "hk_income", [{"ts_code": "00700.HK", "period": "20251231"}]), ("Hong Kong, US, FX", "us_basic", [{}]),
    ("Hong Kong, US, FX", "us_daily", [DAY]), ("Hong Kong, US, FX", "fx_obasic", [{}]), ("Hong Kong, US, FX", "fx_daily", [{"trade_date": "20261230"}]),
    ("Macro", "cn_gdp", [{}]), ("Macro", "cn_cpi", [{}]), ("Macro", "cn_ppi", [{}]), ("Macro", "cn_m", [{}]), ("Macro", "sf_month", [{}]),
    ("Macro", "cn_pmi", [{}]),
    ("News and text", "news", [{"src": "sina", "start_date": "2026-12-31 09:00:00", "end_date": "2026-12-31 10:00:00"}]),
    ("News and text", "major_news", [{"start_date": "2026-12-31 00:00:00", "end_date": "2026-12-31 23:59:59"}]),
    ("News and text", "cctv_news", [{"date": "20261230"}]), ("News and text", "anns_d", [{"ann_date": "20261230"}]),
    ("News and text", "irm_qa_sh", [{"trade_date": "20261230"}]), ("News and text", "irm_qa_sz", [{"trade_date": "20261230"}]),
    ("News and text", "research_report", [{"trade_date": "20261230"}]), ("News and text", "npr", [{"start_date": "2026-12-01 00:00:00", "end_date": "2026-12-31 23:59:59"}]),
]

out = Path(__file__).resolve().parents[1] / "docs" / f"tushare_probe_{time.strftime('%Y-%m-%d')}.json"
done = json.loads(out.read_text(encoding="utf-8")) if out.exists() else {}
for cat, api, tries in APIS:
    if api in done and done[api]["status"] == "ok":
        continue
    rec = {"category": cat, "status": "empty", "rows": 0, "columns": [], "params": None, "error": ""}
    for p in tries:
        t0 = time.monotonic()
        try:
            df = ts(api, **p)
        except Stop as e:
            rec.update(status="error", error=str(e)[:300], params=p)
            if "network" in str(e) or "rate-limited" in str(e) or "returned 401" in str(e):
                print("STOP", e); out.write_text(json.dumps(done, ensure_ascii=False, indent=1), encoding="utf-8"); sys.exit(1)
            continue
        rec.update(status="ok" if len(df) else "empty", rows=len(df), columns=list(df.columns), params=p, error="", secs=round(time.monotonic() - t0, 1))
        if len(df):
            break
    done[api] = rec
    print(f"{cat:24} {api:22} {rec['status']:6} rows {rec['rows']:>6} cols {len(rec['columns']):>4} {rec['error'][:90]}", flush=True)
    out.write_text(json.dumps(done, ensure_ascii=False, indent=1), encoding="utf-8")
