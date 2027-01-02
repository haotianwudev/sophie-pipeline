"""The China data jobs (src/tools/china_data.py) without a network: every site is a fake, every folder is temporary."""

import hashlib
import importlib.util
import io
import json
import tarfile
import urllib.error
import urllib.parse
from pathlib import Path

import pandas as pd
import pytest

from src.tools import china_data as cd

REPO = Path(__file__).resolve().parent.parent


@pytest.fixture(autouse=True)
def world(tmp_path, monkeypatch):
    monkeypatch.setattr(cd, "DATA", tmp_path / "data")
    monkeypatch.setattr(cd, "STATE", tmp_path / "state")
    monkeypatch.setattr(cd.time, "sleep", lambda s: None)

    def no_network(*a, **k):
        raise AssertionError("a test reached for the network")

    monkeypatch.setattr(cd, "_open", no_network)
    monkeypatch.setattr(cd, "_relay_post", no_network)
    monkeypatch.setattr(cd, "ak", no_network)
    monkeypatch.setattr(cd, "_load_xunxiaotong", lambda: ("https://xunxiaotong.cn/data", ""))
    monkeypatch.setattr(cd, "_LAST_TS_CALL", 0.0)
    from src.tools import relay_guard

    monkeypatch.setattr(relay_guard, "LOCKS", tmp_path / "locks")   # never the real relay lock
    return tmp_path


def qlib(names, folder="csi300"):
    q = cd.DATA / "qlib" / "cn_qlib"
    (q / "instruments").mkdir(parents=True, exist_ok=True)
    for n in ("csi300", "csi500"):
        rows = names if n == folder else []
        (q / "instruments" / f"{n}.txt").write_text("".join(f"{s}\t2010-01-01\t2020-01-01\n" for s in rows) or "SH999999\t2010-01-01\t2011-01-01\n")
    for s in names:
        (q / "features" / s.lower()).mkdir(parents=True, exist_ok=True)
        (q / "features" / s.lower() / "close.day.bin").write_bytes(b"")


def answers(monkeypatch, *replies):
    """The site's next answers, in order; returns the questions it was asked."""
    asked, left = [], list(replies)

    def fake(url, timeout=90):
        asked.append(dict(urllib.parse.parse_qsl(url.partition("?")[2])))
        r = left.pop(0)
        if isinstance(r, Exception):
            raise r
        return io.BytesIO(r if isinstance(r, bytes) else json.dumps(r).encode())

    monkeypatch.setattr(cd, "_open", fake)
    return asked


def page(rows, count=None, pages=1):
    return {"result": {"data": rows, "count": len(rows) if count is None else count, "pages": pages}, "code": 0}


# ---- files

def test_a_replaced_file_is_kept_and_an_empty_answer_replaces_nothing():
    f = cd.DATA / "cn_flows" / "x.parquet"
    cd.replace(pd.DataFrame({"a": [1]}), f)
    cd.replace(pd.DataFrame({"a": [2]}), f)
    kept = list((cd.DATA / "cn_superseded").rglob("x.parquet"))
    assert pd.read_parquet(f).a[0] == 2 and len(kept) == 1 and pd.read_parquet(kept[0]).a[0] == 1
    with pytest.raises(cd.Stop):
        cd.replace(pd.DataFrame({"a": []}), f)
    assert pd.read_parquet(f).a[0] == 2 and not list(cd.DATA.rglob("*.tmp"))


def test_a_saved_file_is_never_rewritten():
    f = cd.DATA / "a.parquet"
    cd.save_new(pd.DataFrame({"a": [1]}), f)
    with pytest.raises(cd.Stop):
        cd.save_new(pd.DataFrame({"a": [2]}), f)
    assert pd.read_parquet(f).a[0] == 1


# ---- Eastmoney

def test_eastmoney_reads_every_page_and_checks_the_count(monkeypatch):
    asked = answers(monkeypatch, page([{"A": 1}], 2, 2), page([{"A": 2}], 2, 2))
    assert list(cd.eastmoney("R", "A", "(x)", "A,B").A) == [1, 2]
    assert [q["pageNumber"] for q in asked] == ["1", "2"] and asked[0]["sortTypes"] == "1,1"
    answers(monkeypatch, page([{"A": 1}], 3))
    with pytest.raises(cd.Stop, match="1 rows of 3"):
        cd.eastmoney("R", "A", "(x)", "A")


def test_a_refusal_stops_at_once_and_a_broken_line_is_tried_again(monkeypatch):
    refused = urllib.error.HTTPError("u", 403, "no", {}, None)
    asked = answers(monkeypatch, refused, page([{"A": 1}]))
    with pytest.raises(cd.Stop, match="403"):
        cd.eastmoney("R", "A", "(x)", "A")
    assert len(asked) == 1
    answers(monkeypatch, OSError("cut"), page([{"A": 1}]))
    assert len(cd.eastmoney("R", "A", "(x)", "A")) == 1
    answers(monkeypatch, {"result": None, "code": 9201, "message": "none"})
    assert cd.eastmoney("R", "A,B", "(x)", "A").empty
    answers(monkeypatch, {"result": None, "code": 9501, "message": "bad column"})
    with pytest.raises(cd.Stop, match="bad column"):
        cd.eastmoney("R", "A", "(x)", "A")


# ---- steps

def test_statements_wait_for_the_deadline_and_skip_what_is_there(monkeypatch):
    seen = []
    monkeypatch.setattr(cd, "eastmoney", lambda report, cols, where, sort, pause=2: seen.append((report, where)) or pd.DataFrame({"SECUCODE": ["600000.SH"]}))
    for q in pd.date_range("2005-12-31", "2026-06-30", freq="QE"):
        for t in cd.STATEMENTS:
            f = cd.DATA / "cn_statements" / t / f"{q:%Y%m%d}.parquet"
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_bytes(b"old")
    assert cd.statements(pd.Timestamp("2026-10-31")).startswith("0 new")   # the deadline of September is that day
    assert cd.statements(pd.Timestamp("2026-11-01")).startswith("3 new")
    assert len(seen) == 3 and all("2026-09-30" in w for _, w in seen)
    assert cd.deadline(pd.Timestamp("2026-12-31")) == pd.Timestamp("2027-04-30")


def test_one_each_stops_after_four_failures_and_goes_on_later(monkeypatch):
    calls = []

    def site(name, **kw):
        calls.append(kw["symbol"])
        if kw["symbol"] != "0":
            raise ValueError("no")
        return pd.DataFrame({"mixed": [1, "a", None]})

    monkeypatch.setattr(cd, "ak", site)
    jobs = [("d", str(i), "f", {"symbol": str(i)}) for i in range(9)]
    with pytest.raises(cd.Stop, match="4 failures"):
        cd._one_each(jobs)
    assert calls == ["0", "1", "2", "3", "4"]
    assert (cd.DATA / "cn_flows" / "d" / "0.parquet").exists()
    calls.clear()
    assert cd._one_each(jobs[:2]) == "0 new files of 2, not answered: d 1" and calls == ["1"]


def test_etf_shares_ask_only_for_finished_weeks(monkeypatch):
    today = pd.Timestamp.today().normalize()
    f = cd.DATA / "qlib" / "cn_qlib" / "calendars" / "day.txt"
    f.parent.mkdir(parents=True)
    f.write_text("\n".join(f"{d:%Y-%m-%d}" for d in pd.bdate_range(today - pd.Timedelta(days=30), today + pd.Timedelta(days=30))))
    got = []
    monkeypatch.setattr(cd, "_one_each", lambda jobs: got.extend(jobs) or "")
    cd.etf_shares()
    this_week = today.to_period("W").start_time
    assert got and all(pd.Timestamp(j[1]) < this_week for j in got)


def test_pairs_are_matched_by_name_or_by_the_known_list_and_never_twice():
    pairs = pd.DataFrame({"代码": ["00001", "03996", "00002"], "名称": ["甲公司股份", "中国能源建设", "无名"]})
    owners = pd.DataFrame({"证券代码": ["000009"], "证券简称": ["甲公司"]})
    t = cd.match_names(pairs, owners).set_index("h").a
    assert t["00001"] == "SZ000009" and t["03996"] == "SH601868" and pd.isna(t["00002"]) and t["06837"] == "SH600837"
    f = cd.DATA / "cn_flows" / "ah_match.parquet"
    cd.save_new(t.reset_index(), f)
    before = f.read_bytes()
    assert "stay as they are" in cd.hk_match() and f.read_bytes() == before


def test_members_keep_dead_companies_and_need_a_price_file():
    qlib(["SH600001", "SZ000001"])
    assert cd.members() == ["SH600001", "SZ000001"]     # SH999999 has no price file
    assert cd.secucode("SZ000001") == "000001.SZ"


def test_fill_asks_only_for_what_is_missing(monkeypatch):
    qlib(["SH600001", "SH600002", "SH600003"])
    root = cd.DATA / "cn_statements"
    cd.save_new(pd.DataFrame({"SECUCODE": ["600001.SH"]}), root / "income" / "20200331.parquet")
    cd.save_new(pd.DataFrame({"SECUCODE": ["600001.SH", "600002.SH"]}), root / "audit_opinion.parquet")
    asked = []

    def site(report, cols, key, codes, sort, extra="", batch=40, pause=.5):
        asked.append((report, tuple(codes)))
        kind = report.removeprefix("RPT_F10_FINANCE_")[0]
        mine = {"G": "600002.SH", "B": "600003.SH"}.get(kind)      # one general company and one bank
        if mine not in codes:
            return pd.DataFrame()
        return pd.DataFrame([{"SECUCODE": mine, "REPORT_DATE": "2020-03-31", "NOTICE_DATE": "2020-04-30", **{c: 7.0 for c in cols.split(",")[3:]}}])

    monkeypatch.setattr(cd, "by_codes", site)
    assert cd.fill() == "figures of 2 of 2 companies; opinions of 1 of 1"
    assert not any("600001.SH" in codes for _, codes in asked)
    second = pd.read_parquet(root / "statements_filled2.parquet").set_index("SECUCODE")
    assert second.TOTAL_OPERATE_INCOME.to_dict() == {"600002.SH": 7.0, "600003.SH": 7.0} and "OPERATE_INCOME" not in second


def test_values_are_saved_once_and_only_while_fresh(monkeypatch):
    now = pd.Timestamp("2027-01-02")
    for day in ("2026-12-20", "2027-01-05"):
        with pytest.raises(cd.Stop):
            cd.fresh_values(day, now)
    rows = pd.DataFrame({"SECUCODE": [f"{i:06d}.SZ" for i in range(5001)], "PB_MRQ": 1.0, "CLOSE_PRICE": 2.0})
    monkeypatch.setattr(cd, "eastmoney", lambda *a, **k: rows)
    cd.fresh_values("2026-12-31", now)
    x = pd.read_parquet(cd.DATA / "cn_paper" / "values" / "20261231.parquet")
    assert x.index[0] == "SZ000000" and list(x.columns) == ["pb", "close"]
    assert "already saved" in cd.fresh_values("2026-12-31", now)


def release(tag, body, sha=None):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as t:
        info = tarfile.TarInfo("qlib_bin/calendars/day.txt")
        info.size = len(body)
        t.addfile(info, io.BytesIO(body))
    a = buf.getvalue()
    assets = [{"name": n, "browser_download_url": "http://x/" + n} for n in ("qlib_bin.manifest.json", "qlib_bin.tar.gz")]
    m = {"release_tag": tag, "target_trade_date": tag, "archive_sha256": "sha256:" + (sha or hashlib.sha256(a).hexdigest())}
    return {"assets": assets}, m, a


def test_new_prices_replace_the_old_ones_only_when_whole(monkeypatch):
    live = cd.DATA / "cn_paper" / "qlib" / "calendars" / "day.txt"
    answers(monkeypatch, *release("2026-12-30", b"one"))
    assert cd.fresh_prices() == "prices to 2026-12-30" and live.read_bytes() == b"one"
    answers(monkeypatch, *release("2026-12-30", b"one")[:2])
    assert "already" in cd.fresh_prices()
    answers(monkeypatch, *release("2026-12-31", b"two", sha="0"))
    with pytest.raises(cd.Stop, match="checksum"):
        cd.fresh_prices()
    assert live.read_bytes() == b"one" and json.loads((cd.DATA / "cn_paper" / "release.json").read_text())["release_tag"] == "2026-12-30"
    answers(monkeypatch, *release("2026-12-31", b"two"))
    cd.fresh_prices()
    assert live.read_bytes() == b"two"
    assert sorted(p.name for p in (cd.DATA / "cn_paper").iterdir()) == ["qlib", "release.json"]


# ---- running

def step(name, fn):
    return cd.Step(name, fn, "x", False)


def bad():
    raise cd.Stop("the site refused")


def test_a_job_stops_at_the_first_failure_and_says_so():
    ran = []
    s = cd.run_steps("j", [step("a", lambda: "fine"), step("b", bad), step("c", lambda: ran.append(1))])
    on_disk = json.loads((cd.STATE / "j.json").read_text(encoding="utf-8"))
    assert s == on_disk and not s["ok"] and "stopped at b: the site refused" in s["summary"] and "a: fine" in s["summary"] and not ran
    assert cd.run_steps("j", [step("a", lambda: "fine")])["ok"] and not (cd.STATE / "running.lock").exists()


def test_a_second_job_does_not_start_and_leaves_the_status_alone():
    with cd.lock(cd.STATE):
        s = cd.run_steps("j", [step("a", lambda: "fine")])
    assert not s["ok"] and "another China job" in s["summary"] and not (cd.STATE / "j.json").exists()
    assert not (cd.STATE / "running.lock").exists()


def _cli():
    spec = importlib.util.spec_from_file_location("china_run", REPO / "china-data" / "run.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_every_job_is_in_the_registry_and_dry_runs_without_writing(capsys, monkeypatch):
    import tomllib

    monkeypatch.setattr("sys.stdout.reconfigure", lambda **k: None, raising=False)
    jobs = tomllib.loads((REPO / "jobs.toml").read_text(encoding="utf-8"))["jobs"]
    etl = {n: j for n, j in jobs.items() if n.startswith(("bronze-cn-", "silver-cn-", "legacy-cn-"))}
    assert set(etl) == set(cd.JOBS)
    run = _cli()
    for name, j in etl.items():
        assert j["run"] == ["china-data/run.py", name] and j["status"] == f"data/china_data/{name}.json" and j["writes"] == "local"
        assert run.main(j["dry_run"][1:]) == 0
        out = capsys.readouterr().out
        assert all(s.name in out for s in cd.JOBS[name])
        assert ("nothing" in j["overwrites"]) == (not any(s.replaces for s in cd.JOBS[name])), name
    # Zero-downtime legacy CLI alias still dry-runs without writing.
    assert run.main(["china-tushare", "--dry-run"]) == 0
    assert "stock-basic" in capsys.readouterr().out
    assert not cd.DATA.exists() and not cd.STATE.exists()


# ---- XunXiaoTong (Tushare relay)

def test_ts_handles_429_retry_after_and_auth_errors(monkeypatch):
    monkeypatch.setattr(cd, "_load_xunxiaotong", lambda: ("https://xunxiaotong.cn/data", "tsr-test"))
    replies = [
        (429, {"Retry-After": "1"}, b"rate limited"),
        (200, {}, json.dumps({"code": 0, "data": {"fields": ["ts_code", "close"], "items": [["000001.SZ", 12.3]]}}).encode()),
    ]
    seen = []

    def fake_post(url, body, headers, timeout=60):
        seen.append((url, body["api_name"], headers["Authorization"]))
        return replies.pop(0)

    monkeypatch.setattr(cd, "_relay_post", fake_post)
    df = cd.ts("daily", ts_code="000001.SZ")
    assert len(df) == 1 and df.iloc[0]["ts_code"] == "000001.SZ" and len(seen) == 2
    assert seen[0][2] == "Bearer tsr-test"

    monkeypatch.setattr(cd, "_relay_post", lambda *a, **k: (401, {}, b"bad key"))
    with pytest.raises(cd.Stop, match="401"):
        cd.ts("daily")



def test_ts_retries_a_dropped_connection_then_stops(monkeypatch):
    monkeypatch.setattr(cd, "_load_xunxiaotong", lambda: ("https://xunxiaotong.cn/data", "tsr-test"))
    waits = []
    monkeypatch.setattr(cd.time, "sleep", waits.append)
    ok = (200, {}, json.dumps({"code": 0, "data": {"fields": ["ts_code"], "items": [["000001.SZ"]]}}).encode())
    replies = [OSError("reset"), OSError("reset"), ok]

    def fake_post(*a, **k):
        r = replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(cd, "_relay_post", fake_post)
    assert len(cd.ts("daily")) == 1
    assert [w for w in waits if w >= 5] == [5, 15]

    def always_down(*a, **k):
        raise OSError("down")

    monkeypatch.setattr(cd, "_relay_post", always_down)
    with pytest.raises(cd.Stop, match="network error 6 times"):
        cd.ts("daily")


def test_month_trade_days_are_the_first_two_days_of_each_month():
    days = ["20261229", "20261230", "20261231", "20270104", "20270105", "20270106", "20270201", "20270202"]
    assert cd.month_trade_days(days) == ["20270104", "20270105", "20270201", "20270202"]
    assert cd.month_trade_days(days, 1) == ["20270104", "20270201"]

def test_china_tushare_steps_and_fresh_values_default(monkeypatch):
    monkeypatch.setattr(cd, "_load_xunxiaotong", lambda: ("https://xunxiaotong.cn/data", "tsr-test"))
    calls = []

    def fake_ts(api_name, fields="", pause=cd.XUNXIAOTONG_PAUSE, timeout=60, **params):
        calls.append((api_name, params))
        if api_name == "stock_basic":
            st = params["list_status"]
            if st == "P":
                return pd.DataFrame(columns=["ts_code", "list_status"])
            return pd.DataFrame({"ts_code": [f"00000{'1' if st == 'L' else '2'}.SZ"], "list_status": [st]})
        if api_name == "trade_cal":
            return pd.DataFrame({"cal_date": ["20261229", "20261230"], "is_open": [1, 1]})
        if api_name == "daily_basic" and params.get("trade_date") == "20261231":
            return pd.DataFrame({"ts_code": [f"{i:06d}.SH" for i in range(5001)], "pb": [1.5] * 5001, "close": [10.0] * 5001})
        dt = params.get("trade_date") or params.get("report_date") or params.get("ann_date") or params.get("period") or "20261229"
        return pd.DataFrame({"ts_code": [f"{i:06d}.SH" for i in range(120)], "trade_date": [dt] * 120})

    monkeypatch.setattr(cd, "ts", fake_ts)
    assert "2 stocks (1 delisted)" in cd.tushare_stock_basic()
    assert (cd.DATA / "cn_tushare" / "stock_basic.parquet").exists()

    assert "2 new days" in cd.tushare_daily_basic()
    assert "0 new days of 0 missing" in cd.tushare_daily_basic()  # resumable: skips saved dates

    msg = cd.fresh_values("2026-12-31", today=pd.Timestamp("2026-12-31"))
    assert "XunXiaoTong" in msg and (cd.DATA / "cn_paper" / "values" / "20261231.parquet").exists()

    monkeypatch.setenv("CN_TUSHARE_LIMIT_DAYS", "trade")
    assert "0 new days of 0 missing" in cd.tushare_stk_limit()  # 2026-12-29 and -30 are not the first days of a month
    monkeypatch.delenv("CN_TUSHARE_LIMIT_DAYS")
    assert "2 new days" in cd.tushare_stk_limit()

    assert "2 new days" in cd.tushare_moneyflow()
    assert "2 new days" in cd.tushare_report_rc()
    assert "convertible bonds" in cd.tushare_cb_market()
    assert (cd.DATA / "cn_tushare" / "cb_basic.parquet").exists()

    monkeypatch.setenv("CN_TUSHARE_VIP_START", "2025-12-31")
    assert "10 new quarterly VIP files" in cd.tushare_vip_statements(now=pd.Timestamp("2026-05-01"))
    assert "0 new quarterly VIP files" in cd.tushare_vip_statements(now=pd.Timestamp("2026-05-01"))




def test_ts_all_follows_a_page_cut_at_a_round_count(monkeypatch):
    asked = []

    def fake_ts(api_name, fields="", pause=cd.XUNXIAOTONG_PAUSE, timeout=60, **params):
        asked.append(params.get("offset", 0))
        left = 8650 - params.get("offset", 0)
        return pd.DataFrame({"ts_code": [f"{i:06d}.SH" for i in range(min(7000, left))]})

    monkeypatch.setattr(cd, "ts", fake_ts)
    df = cd.ts_all("balancesheet_vip", period="20260930")
    assert len(df) == 8650 and asked == [0, 7000]

    asked.clear()  # a short answer costs no second call
    monkeypatch.setattr(cd, "ts", lambda *a, **k: asked.append(k.get("offset", 0)) or pd.DataFrame({"x": range(5580)}))
    assert len(cd.ts_all("daily", trade_date="20261231")) == 5580 and asked == [0]

    asked.clear()  # a round count that is the whole answer: one more call, which comes back empty
    monkeypatch.setattr(cd, "ts", lambda *a, **k: asked.append(k.get("offset", 0)) or pd.DataFrame({"x": range(0 if k.get("offset") else 3000)}))
    assert len(cd.ts_all("moneyflow", trade_date="20170619")) == 3000 and asked == [0, 3000]


def test_prebuilt_signal_steps_ask_only_for_their_own_columns_and_days(monkeypatch):
    """stk_factor_pro is asked for the back-adjusted columns only, and cyq_perf never asks for days before it starts."""
    calls = []

    def fake_ts(api_name, fields="", pause=cd.XUNXIAOTONG_PAUSE, timeout=60, **params):
        calls.append((api_name, fields, params.get("trade_date"), params.get("offset", 0)))
        dt = params.get("trade_date") or "20261230"
        off = params.get("offset", 0)
        rows = max(0, 500 - off)  # under 1,000 rows: ts_all asks no second page for these
        cols = {"ts_code": [f"{i:06d}.SH" for i in range(off, off + rows)], "trade_date": [dt] * rows}
        if api_name == "stk_factor_pro":
            cols["close_hfq"] = [10.0] * rows
        return pd.DataFrame(cols)

    monkeypatch.setattr(cd, "ts", fake_ts)
    monkeypatch.setattr(cd, "_ts_trade_dates", lambda *a, **k: ["20171229", "20180102", "20261230"])

    msg = cd.tushare_cyq_perf()
    asked_days = [c[2] for c in calls if c[0] == "cyq_perf"]
    assert asked_days == ["20180102", "20261230"]  # 2017-12-29 is before cyq_perf starts: never asked
    assert "2 new days of 2 missing" in msg and (cd.DATA / "cn_tushare" / "cyq_perf" / "20180102.parquet").exists()

    calls.clear()
    msg = cd.tushare_stk_factor_pro()
    fields = [c[1] for c in calls if c[0] == "stk_factor_pro"][0]
    assert "close_hfq" in fields and "_bfq" not in fields and "_qfq" not in fields
    assert len(fields.split(",")) == 84 and "ts_code" in fields.split(",")[0]
    assert "3 new days of 3 missing" in msg

    calls.clear()
    msg = cd.tushare_stk_nineturn()
    assert "3 new days of 3 missing" in msg and (cd.DATA / "cn_tushare" / "stk_nineturn" / "20261230.parquet").exists()

    # resumable: nothing is asked twice
    calls.clear()
    assert "0 new days of 0 missing" in cd.tushare_stk_nineturn() and calls == []


def test_reference_tables_are_replaced_only_when_whole(monkeypatch):
    asked = []

    def fake_ts(api_name, fields="", pause=cd.XUNXIAOTONG_PAUSE, timeout=60, **params):
        asked.append(api_name)
        n = {"trade_cal": 8000, "index_daily": 5000, "index_weight": 2500, "index_member_all": 3000, "namechange": 12000}[api_name]
        if params.get("offset"):
            n = 0
        return pd.DataFrame({"trade_date": ["20261231"] * n, "x": range(n)})

    monkeypatch.setattr(cd, "ts", fake_ts)
    msg = cd.tushare_reference(pd.Timestamp("2026-12-31"))
    assert "index members" in msg and all((cd.DATA / "cn_tushare" / f"{f}.parquet").exists()
                                         for f in ("trade_cal", "index_daily", "index_weight", "sw_members", "namechange"))
    assert asked.count("index_weight") == 2 * 22 + 13  # CSI 300+500 (2005-2026) + CSI 1000 (2014-2026)
    monkeypatch.setattr(cd, "ts", lambda *a, **k: pd.DataFrame({"trade_date": ["20261231"] * 3}))
    with pytest.raises(cd.Stop, match="nothing replaced"):
        cd.tushare_reference(pd.Timestamp("2026-12-31"))


def test_fresh_through_waits_for_the_day(monkeypatch):
    with pytest.raises(cd.Stop, match="nothing yet"):
        cd.fresh_through("2026-12-31")
    (cd.DATA / "cn_paper").mkdir(parents=True)
    (cd.DATA / "cn_paper" / "release.json").write_text('{"target_trade_date": "2026-12-30"}', encoding="utf-8")
    with pytest.raises(cd.Stop, match="covers only 2026-12-30, not 2026-12-31"):
        cd.fresh_through("2026-12-31")
    assert "reach 2026-12-30" in cd.fresh_through("2026-12-30")


def test_the_relay_is_one_call_at_a_time_for_every_program(tmp_path, monkeypatch):
    import subprocess
    import sys
    import textwrap

    from src.tools import relay_guard

    import threading

    monkeypatch.setattr(cd.time, "sleep", lambda s: threading.Event().wait(s))   # this test waits for real (the fixture's sleep does not)
    folder = tmp_path / "locks"
    holder = subprocess.Popen([sys.executable, "-c", textwrap.dedent(f"""
        import sys, time
        sys.path.insert(0, {str(REPO)!r})
        from src.tools.relay_guard import relay_turn
        with relay_turn(0, folder=__import__("pathlib").Path({str(folder)!r})):
            print("held", flush=True)
            time.sleep(1.5)
        """)], stdout=subprocess.PIPE, text=True)
    assert holder.stdout.readline().strip() == "held"   # another program has the turn
    t0 = __import__("time").monotonic()
    with relay_guard.relay_turn(0, folder=folder):
        waited = __import__("time").monotonic() - t0
    holder.wait(10)
    assert waited > 1.0   # it waited for the other program
    t0 = __import__("time").monotonic()
    with relay_guard.relay_turn(1.0, folder=folder):   # the pause counts from anyone's last call
        assert __import__("time").monotonic() - t0 > 0.8
    holder = subprocess.Popen([sys.executable, "-c", textwrap.dedent(f"""
        import sys, time
        sys.path.insert(0, {str(REPO)!r})
        from src.tools.relay_guard import relay_turn
        with relay_turn(0, folder=__import__("pathlib").Path({str(folder)!r})):
            print("held", flush=True)
            time.sleep(3)
        """)], stdout=subprocess.PIPE, text=True)
    holder.stdout.readline()
    monkeypatch.setattr(relay_guard, "LOCKS", folder)
    monkeypatch.setattr(relay_guard, "WAIT", 0.5)
    monkeypatch.setattr(cd, "_load_xunxiaotong", lambda: ("https://xunxiaotong.cn/data", "tsr-test"))
    monkeypatch.setattr(cd, "relay_turn", lambda pause: relay_guard.relay_turn(pause, wait=0.5))
    with pytest.raises(cd.Stop, match="held the XunXiaoTong relay"):
        cd.ts("daily")
    holder.wait(10)


def test_a_day_step_with_asof_fails_until_that_day_is_published(monkeypatch):
    """Tushare answers a day it has not published with no rows: with --asof the step must fail so the desk retries."""
    monkeypatch.setattr(cd, "_ts_trade_dates", lambda *a, **k: ["20261230", "20261231"])
    published = {"20261230"}
    monkeypatch.setattr(cd, "ts_all", lambda api, fields="", trade_date="": pd.DataFrame(
        {"ts_code": [f"{i:06d}.SZ" for i in range(200)] if trade_date in published else []}))
    monkeypatch.setenv("CN_ASOF", "2026-12-31")
    with pytest.raises(cd.Stop, match="2026-12-31"):
        cd.tushare_daily_prices()
    with pytest.raises(cd.Stop, match="daily_basic"):
        cd.tushare_daily_basic()
    published.add("20261231")
    assert "1 new days" in cd.tushare_daily_prices() and "1 new days" in cd.tushare_daily_basic()
    monkeypatch.delenv("CN_ASOF")
    cd.tushare_daily_basic()   # without --asof (the backfill) a missing day is never an error


def test_the_backfill_keeps_clear_of_a_scheduled_china_job_before_it_is_due(tmp_path):
    """The desk adds a day only when it comes due: the backfill must read the schedule too, or a chunk started just
    before holds the China lock the job needs."""
    import datetime as dt
    import importlib.util
    import json

    spec_ = importlib.util.spec_from_file_location("backfill", REPO / "china-data" / "backfill.py")
    bf = importlib.util.module_from_spec(spec_)
    spec_.loader.exec_module(bf)
    (tmp_path / "jobs").mkdir()
    (tmp_path / "jobs" / "jobs.json").write_text(json.dumps({"jobs": {
        "legacy-cn-x": {"run": ["x"], "cwd": str(tmp_path), "on": "sat", "at": "07:00", "tz": "America/New_York", "locks": ["china-data"]},
        "other": {"run": ["y"], "cwd": str(tmp_path), "on": "sat", "at": "06:00", "tz": "America/New_York"}}}), encoding="utf-8")
    now = dt.datetime(2027, 1, 2, 11, 0, tzinfo=dt.timezone.utc)   # Saturday 06:00 New York
    assert bf.scheduled_soon(now + dt.timedelta(minutes=98), now, tmp_path) == "legacy-cn-x is due at " + \
        dt.datetime(2027, 1, 2, 12, 0, tzinfo=dt.timezone.utc).astimezone().strftime("%H:%M")
    assert bf.scheduled_soon(now + dt.timedelta(minutes=30), now, tmp_path) == ""   # not before the chunk ends
    assert bf.scheduled_soon(now, now, tmp_path / "nowhere") == ""
