"""Silver layer builders for China A-share & A/H serving datasets (zero external network calls).

Reads immutable Bronze files under `<DATA>/cn_tushare/` (plus immutable historical HK base `<DATA>/cn_flows/h_price/`),
validates data-quality gates (fail closed), swaps outputs atomically, and emits `_ready/<dataset>/<asof>.json` manifests:

- `cn-qlib`    -> `cn_paper/qlib/` + `cn_paper/release.json`
- `cn-sectors` -> `cn_paper/sectors.parquet`
- `cn-hk`      -> `cn_paper/h_price/*.parquet`
- `cn-values`  -> `cn_paper/values/<YYYYMMDD>.parquet` (immutable once written)
"""

from __future__ import annotations

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from . import etl_manifest as em

# Verified 1-to-1 SW2021 level-1 mapping between Tushare `index_member_all.l1_code` and the 2-digit prefix read by
# frozen `combined_book.py` (`industry_code.str[:2]`), checked against `cn_paper/sectors.parquet` (31/31, 800/800 CSI 300+500).
SW2021_L1_PREFIX: dict[str, str] = {
    "801010.SI": "11",  # 农林牧渔
    "801030.SI": "22",  # 基础化工
    "801040.SI": "23",  # 钢铁
    "801050.SI": "24",  # 有色金属
    "801080.SI": "27",  # 电子
    "801110.SI": "33",  # 家用电器
    "801120.SI": "34",  # 食品饮料
    "801130.SI": "35",  # 纺织服饰
    "801140.SI": "36",  # 轻工制造
    "801150.SI": "37",  # 医药生物
    "801160.SI": "41",  # 公用事业
    "801170.SI": "42",  # 交通运输
    "801180.SI": "43",  # 房地产
    "801200.SI": "45",  # 商贸零售
    "801210.SI": "46",  # 社会服务
    "801230.SI": "51",  # 综合
    "801710.SI": "61",  # 建筑材料
    "801720.SI": "62",  # 建筑装饰
    "801730.SI": "63",  # 电力设备
    "801740.SI": "65",  # 国防军工
    "801750.SI": "71",  # 计算机
    "801760.SI": "72",  # 传媒
    "801770.SI": "73",  # 通信
    "801780.SI": "48",  # 银行
    "801790.SI": "49",  # 非银金融
    "801880.SI": "28",  # 汽车
    "801890.SI": "64",  # 机械设备
    "801950.SI": "74",  # 煤炭
    "801960.SI": "75",  # 石油石化
    "801970.SI": "76",  # 环保
    "801980.SI": "77",  # 美容护理
}

INDEX_INSTRUMENTS = {
    "000300.SH": ("csi300", 300),
    "000905.SH": ("csi500", 500),
    "000852.SH": ("csi1000", 1000),
}

LEFT_HK = ("06837", "00350", "00042", "01839", "06116", "01533")
QLIB_FIELDS = ("open", "high", "low", "close", "adjclose", "factor", "volume", "amount", "change", "vwap")


def _to_qlib_sym(ts_code: str) -> str:
    """'600519.SH' -> 'SH600519'."""
    code, mkt = ts_code.split(".")
    return f"{mkt}{code}"


def _fmt_date(yyyymmdd: str) -> str:
    s = str(yyyymmdd).strip()
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}" if len(s) == 8 and s.isdigit() else s[:10]


def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def _atomic_write_df(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    df.to_parquet(tmp)
    os.replace(tmp, path)


def _atomic_write_text(text: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _write_bin(path: Path, series: np.ndarray) -> bool:
    """Write one Qlib `<f4` feature file (`[start_idx, v_start, ..., v_end]`). Returns False if all-NaN."""
    finite = np.flatnonzero(~np.isnan(series))
    if finite.size == 0:
        return False
    a, b = int(finite[0]), int(finite[-1])
    out = np.empty(b - a + 2, dtype="<f4")
    out[0] = np.float32(a)
    out[1:] = series[a:b + 1].astype("<f4", copy=False)
    path.parent.mkdir(parents=True, exist_ok=True)
    out.tofile(path)
    return True


def _build_intervals(
    weight_df: pd.DataFrame,
    index_code: str,
    asof_ymd: str,
    open_days: list[str],
) -> tuple[list[tuple[str, str, str]], int, str]:
    """Convert month-end `index_weight` snapshots into contiguous `[start, end]` Qlib instrument intervals.

    At every snapshot date `d_k`, membership equals that snapshot exactly and carries forward until the
    trading day before `d_{k+1}` (or `asof_ymd` for the latest snapshot) — zero look-ahead.
    """
    sub = weight_df[(weight_df["index_code"] == index_code) & (weight_df["trade_date"].astype(str) <= asof_ymd)]
    if sub.empty:
        return [], 0, ""
    snaps = sorted(sub["trade_date"].astype(str).unique().tolist())
    latest = snaps[-1]
    latest_n = int(sub[sub["trade_date"].astype(str) == latest]["con_code"].nunique())
    by_snap = {d: set(g["con_code"].astype(str)) for d, g in sub.groupby(sub["trade_date"].astype(str))}
    # Map each snapshot's end date to the last open day strictly before the next snapshot.
    day_arr = np.array(open_days)
    active: dict[str, str] = {}
    intervals: list[tuple[str, str, str]] = []
    for i, d in enumerate(snaps):
        nxt = snaps[i + 1] if i + 1 < len(snaps) else None
        if nxt is not None:
            pos = int(np.searchsorted(day_arr, nxt, side="left")) - 1
            end_d = str(day_arr[pos]) if pos >= 0 else d
        else:
            end_d = asof_ymd
        cur = by_snap[d]
        for code in list(active):
            if code not in cur:
                intervals.append((_to_qlib_sym(code), _fmt_date(active.pop(code)), _fmt_date(prev_end)))
        for code in cur:
            if code not in active:
                active[code] = d
        prev_end = end_d
    for code, start_d in active.items():
        intervals.append((_to_qlib_sym(code), _fmt_date(start_d), _fmt_date(asof_ymd)))
    intervals.sort(key=lambda r: (r[0], r[1]))
    return intervals, latest_n, latest


def _write_instruments(path: Path, intervals: list[tuple[str, str, str]]) -> None:
    lines = [f"{s}\t{a}\t{b}\n" for s, a, b in intervals]
    _atomic_write_text("".join(lines), path)


def _merge_union_intervals(parts: list[list[tuple[str, str, str]]]) -> list[tuple[str, str, str]]:
    """Merge overlapping or adjacent `[start, end]` intervals per symbol (for `csi800.txt`)."""
    by_sym: dict[str, list[tuple[str, str]]] = {}
    for part in parts:
        for s, a, b in part:
            by_sym.setdefault(s, []).append((a, b))
    out: list[tuple[str, str, str]] = []
    for s in sorted(by_sym):
        segs = sorted(by_sym[s])
        cur_a, cur_b = segs[0]
        for a, b in segs[1:]:
            if a <= cur_b:
                if b > cur_b:
                    cur_b = b
            else:
                out.append((s, cur_a, cur_b))
                cur_a, cur_b = a, b
        out.append((s, cur_a, cur_b))
    return out


def latest_open_day(data_root: Path, upto: str | None = None) -> str:
    """Latest open SSE trading date (YYYY-MM-DD) in `cn_tushare/trade_cal.parquet` on or before `upto`."""
    cal_path = Path(data_root) / "cn_tushare" / "trade_cal.parquet"
    if not cal_path.is_file():
        raise em.ContractError(f"missing {cal_path}: run bronze-cn-tushare --step reference first")
    cal = pd.read_parquet(cal_path)
    limit = (upto or datetime.now().strftime("%Y-%m-%d")).replace("-", "")
    days = sorted(cal.loc[(cal["is_open"].astype(int) == 1) & (cal["cal_date"].astype(str) <= limit), "cal_date"].astype(str).unique())
    if not days:
        raise em.ContractError(f"no open trading day <= {limit} in {cal_path}")
    return _fmt_date(days[-1])


def build_qlib(
    data_root: Path,
    asof: str,
    *,
    start: str = "2005-01-01",
    min_stocks_on_asof: int = 5000,
    target_dir: Path | None = None,
    emit_manifest: bool = True,
) -> dict[str, Any]:
    """Build a complete, validated Qlib directory atomically from `cn_tushare` Bronze files."""
    root = Path(data_root)
    ts = root / "cn_tushare"
    asof_ymd = asof.replace("-", "")
    start_ymd = start.replace("-", "")

    for needed in ("trade_cal.parquet", "index_daily.parquet", "index_weight.parquet"):
        if not (ts / needed).is_file():
            raise em.ContractError(f"missing {ts / needed}: run bronze-cn-tushare --step reference first")
    if not (ts / "daily" / f"{asof_ymd}.parquet").is_file():
        raise em.ContractError(f"missing cn_tushare/daily/{asof_ymd}.parquet: run bronze-cn-tushare --step daily-prices first")
    if not (ts / "adj_factor" / f"{asof_ymd}.parquet").is_file():
        raise em.ContractError(f"missing cn_tushare/adj_factor/{asof_ymd}.parquet: run bronze-cn-tushare --step daily-prices first")

    cal = pd.read_parquet(ts / "trade_cal.parquet")
    all_open = sorted(cal.loc[cal["is_open"].astype(int) == 1, "cal_date"].astype(str).unique().tolist())
    open_days = [d for d in all_open if start_ymd <= d <= asof_ymd]
    future_days = [d for d in all_open if d >= start_ymd]
    if not open_days or open_days[-1] != asof_ymd:
        raise em.ContractError(f"asof {asof} is not an open SSE trading day in trade_cal.parquet")
    day_to_i = {d: i for i, d in enumerate(open_days)}
    n_days = len(open_days)

    # Read Bronze daily & adj_factor up to asof (immutable per-day files).
    d_files = sorted(p for p in (ts / "daily").glob("*.parquet") if start_ymd <= p.stem <= asof_ymd)
    a_files = sorted(p for p in (ts / "adj_factor").glob("*.parquet") if start_ymd <= p.stem <= asof_ymd)
    missing_d = [d for d in open_days if d not in {p.stem for p in d_files}]
    missing_a = [d for d in open_days if d not in {p.stem for p in a_files}]

    d_cols = ["ts_code", "trade_date", "open", "high", "low", "close", "pct_chg", "vol", "amount"]
    d_parts = [pd.read_parquet(p, columns=d_cols) for p in d_files]
    a_parts = [pd.read_parquet(p, columns=["ts_code", "trade_date", "adj_factor"]) for p in a_files]
    daily = pd.concat(d_parts, ignore_index=True)
    adj = pd.concat(a_parts, ignore_index=True)
    daily["trade_date"] = daily["trade_date"].astype(str)
    adj["trade_date"] = adj["trade_date"].astype(str)

    no_dupes_daily = not daily.duplicated(["trade_date", "ts_code"]).any()
    no_dupes_adj = not adj.duplicated(["trade_date", "ts_code"]).any()
    if not (no_dupes_daily and no_dupes_adj):
        daily = daily.drop_duplicates(["trade_date", "ts_code"], keep="last")
        adj = adj.drop_duplicates(["trade_date", "ts_code"], keep="last")

    stocks_on_asof = int((daily["trade_date"] == asof_ymd).sum())
    codes = sorted(daily["ts_code"].astype(str).unique().tolist())
    code_to_j = {c: j for j, c in enumerate(codes)}
    n_stocks = len(codes)

    # Map rows into contiguous (n_days, n_stocks) float32 matrices (~125 MB per matrix at full 5.3k x 6k history).
    row_i = daily["trade_date"].map(day_to_i).to_numpy()
    col_j = daily["ts_code"].astype(str).map(code_to_j).to_numpy()
    valid = ~pd.isna(row_i) & ~pd.isna(col_j)
    row_i = row_i[valid].astype(np.int32)
    col_j = col_j[valid].astype(np.int32)
    d_sub = daily.loc[valid]

    raw = {}
    for col in ("open", "high", "low", "close", "pct_chg", "vol", "amount"):
        mat = np.full((n_days, n_stocks), np.nan, dtype=np.float32)
        mat[row_i, col_j] = pd.to_numeric(d_sub[col], errors="coerce").to_numpy(dtype=np.float32)
        raw[col] = mat

    af_mat = np.full((n_days, n_stocks), np.nan, dtype=np.float32)
    ai = adj["trade_date"].map(day_to_i).to_numpy()
    aj = adj["ts_code"].astype(str).map(code_to_j).to_numpy()
    aval = ~pd.isna(ai) & ~pd.isna(aj)
    af_mat[ai[aval].astype(np.int32), aj[aval].astype(np.int32)] = pd.to_numeric(adj.loc[aval, "adj_factor"], errors="coerce").to_numpy(dtype=np.float32)
    # Forward-fill adj_factor only (no look-ahead); fill pre-first-factor with 1.0.
    af_df = pd.DataFrame(af_mat).ffill().fillna(1.0)
    af_mat = af_df.to_numpy(dtype=np.float32)
    del af_df

    # Listing-day close normalized to 1.0, matching chenditc/investment_data semantics:
    # close / factor == raw_close, volume * factor == raw_vol_lots, amount == raw_amount_1k_yuan.
    close_mat = raw["close"]
    has_close = ~np.isnan(close_mat)
    first_idx = np.argmax(has_close, axis=0)
    any_close = has_close.any(axis=0)
    cols_ok = np.flatnonzero(any_close)
    denom = np.ones(n_stocks, dtype=np.float32)
    base_val = close_mat[first_idx[any_close], cols_ok] * af_mat[first_idx[any_close], cols_ok]
    denom[cols_ok] = np.where(base_val > 0, base_val, 1.0)
    factor_mat = af_mat / denom[None, :]

    ohlc_ok = True
    # Check close > 0 on valid bars (guard against corrupt price files).
    if np.any(close_mat[has_close] <= 0):
        ohlc_ok = False

    # Prepare staging directory inside parent for atomic rename on the same filesystem.
    paper = root / "cn_paper"
    live = Path(target_dir) if target_dir is not None else (paper / "qlib")
    new_dir = live.with_name(live.name + "_new")
    old_dir = live.with_name(live.name + "_old")
    shutil.rmtree(new_dir, ignore_errors=True)
    (new_dir / "calendars").mkdir(parents=True, exist_ok=True)
    (new_dir / "instruments").mkdir(parents=True, exist_ok=True)
    (new_dir / "features").mkdir(parents=True, exist_ok=True)

    _atomic_write_text("\n".join(_fmt_date(d) for d in open_days) + "\n", new_dir / "calendars" / "day.txt")
    _atomic_write_text("\n".join(_fmt_date(d) for d in future_days) + "\n", new_dir / "calendars" / "day_future.txt")

    # Stock feature binaries and all.txt intervals.
    all_intervals: list[tuple[str, str, str]] = []
    with np.errstate(divide="ignore", invalid="ignore"):
        adj_open = raw["open"] * factor_mat
        adj_high = raw["high"] * factor_mat
        adj_low = raw["low"] * factor_mat
        adj_close_q = close_mat * factor_mat
        adj_close_abs = close_mat * af_mat
        adj_vol = raw["vol"] / factor_mat
        change_mat = raw["pct_chg"] / np.float32(100.0)
        vwap_mat = np.where(raw["vol"] > 0, (raw["amount"] * np.float32(10.0) / raw["vol"]) * factor_mat, np.nan).astype(np.float32)

    fields_data = {
        "open": adj_open,
        "high": adj_high,
        "low": adj_low,
        "close": adj_close_q,
        "adjclose": adj_close_abs,
        "factor": factor_mat,
        "volume": adj_vol,
        "amount": raw["amount"],
        "change": change_mat,
        "vwap": vwap_mat,
    }
    for j, code in enumerate(codes):
        sym = _to_qlib_sym(code)
        finite = np.flatnonzero(has_close[:, j])
        if finite.size == 0:
            continue
        a, b = int(finite[0]), int(finite[-1])
        all_intervals.append((sym, _fmt_date(open_days[a]), _fmt_date(open_days[b])))
        sym_dir = new_dir / "features" / sym.lower()
        sym_dir.mkdir(parents=True, exist_ok=True)
        for fname, mat in fields_data.items():
            out = np.empty(b - a + 2, dtype="<f4")
            out[0] = np.float32(a)
            out[1:] = mat[a:b + 1, j]
            out.tofile(sym_dir / f"{fname}.day.bin")

    # Free stock matrices before loading indexes.
    del raw, af_mat, factor_mat, fields_data, adj_open, adj_high, adj_low, adj_close_q, adj_close_abs, adj_vol, change_mat, vwap_mat

    # Index binaries (000300.SH, 000905.SH, 000852.SH when available).
    idx_df = pd.read_parquet(ts / "index_daily.parquet")
    idx_df["trade_date"] = idx_df["trade_date"].astype(str)
    idx_latest: dict[str, str] = {}
    for idx_code in INDEX_INSTRUMENTS:
        sub = idx_df[(idx_df["ts_code"] == idx_code) & (idx_df["trade_date"] >= start_ymd) & (idx_df["trade_date"] <= asof_ymd)]
        if sub.empty:
            continue
        sub = sub.drop_duplicates("trade_date", keep="last").sort_values("trade_date")
        idx_latest[idx_code] = sub["trade_date"].iloc[-1]
        pos = sub["trade_date"].map(day_to_i).to_numpy()
        ok = ~pd.isna(pos)
        pos = pos[ok].astype(np.int32)
        sub = sub.loc[ok]
        c_raw = pd.to_numeric(sub["close"], errors="coerce").to_numpy(dtype=np.float32)
        c_fin = np.flatnonzero(~np.isnan(c_raw))
        if c_fin.size == 0:
            continue
        first_c = float(c_raw[c_fin[0]])
        idx_factor = np.float32(1.0 / first_c) if first_c > 0 else np.float32(1.0)
        sym = _to_qlib_sym(idx_code).lower()
        sym_dir = new_dir / "features" / sym
        for fname in ("open", "high", "low", "close"):
            arr = np.full(n_days, np.nan, dtype=np.float32)
            arr[pos] = pd.to_numeric(sub[fname], errors="coerce").to_numpy(dtype=np.float32) * idx_factor
            _write_bin(sym_dir / f"{fname}.day.bin", arr)
        for fname, src_col, mult in (
            ("adjclose", "close", 1.0),
            ("volume", "vol", 1.0),
            ("amount", "amount", 1.0),
            ("change", "pct_chg", 0.01),
        ):
            arr = np.full(n_days, np.nan, dtype=np.float32)
            arr[pos] = pd.to_numeric(sub[src_col], errors="coerce").to_numpy(dtype=np.float32) * np.float32(mult)
            _write_bin(sym_dir / f"{fname}.day.bin", arr)
        f_arr = np.full(n_days, np.nan, dtype=np.float32)
        f_arr[pos] = idx_factor
        _write_bin(sym_dir / "factor.day.bin", f_arr)
        v_arr = np.full(n_days, np.nan, dtype=np.float32)
        v_arr[pos] = c_raw * idx_factor
        _write_bin(sym_dir / "vwap.day.bin", v_arr)

    # Instruments files from index_weight.parquet.
    w_df = pd.read_parquet(ts / "index_weight.parquet")
    w_df["trade_date"] = w_df["trade_date"].astype(str)
    all_intervals.sort(key=lambda r: (r[0], r[1]))
    _write_instruments(new_dir / "instruments" / "all.txt", all_intervals)
    member_counts: dict[str, int] = {}
    member_parts: dict[str, list[tuple[str, str, str]]] = {}
    for idx_code, (iname, _) in INDEX_INSTRUMENTS.items():
        intervals, latest_n, _ = _build_intervals(w_df, idx_code, asof_ymd, open_days)
        if intervals:
            _write_instruments(new_dir / "instruments" / f"{iname}.txt", intervals)
            member_counts[iname] = latest_n
            member_parts[iname] = intervals
    if "csi300" in member_parts and "csi500" in member_parts:
        _write_instruments(new_dir / "instruments" / "csi800.txt", _merge_union_intervals([member_parts["csi300"], member_parts["csi500"]]))

    checks = {
        "no_missing_daily_days": len(missing_d) == 0,
        "no_missing_adj_days": len(missing_a) == 0,
        "no_dupes_daily": no_dupes_daily,
        "no_dupes_adj": no_dupes_adj,
        "min_stocks_on_asof": stocks_on_asof >= min_stocks_on_asof,
        "positive_close": ohlc_ok,
        "csi300_index_fresh": idx_latest.get("000300.SH") == asof_ymd,
        "csi500_index_fresh": idx_latest.get("000905.SH") == asof_ymd,
        "csi300_members_exact": member_counts.get("csi300") == 300 if min_stocks_on_asof >= 500 else member_counts.get("csi300", 0) > 0,
        "csi500_members_exact": member_counts.get("csi500") == 500 if min_stocks_on_asof >= 500 else member_counts.get("csi500", 0) > 0,
    }
    if "000852.SH" in idx_latest:
        checks["csi1000_index_fresh"] = idx_latest.get("000852.SH") == asof_ymd
    if "csi1000" in member_counts and min_stocks_on_asof >= 500:
        checks["csi1000_members_exact"] = member_counts["csi1000"] == 1000

    failed = [k for k, v in checks.items() if not v]
    if failed:
        shutil.rmtree(new_dir, ignore_errors=True)
        raise em.ContractError(
            f"cn-qlib ({asof}) failed DQ checks: {', '.join(failed)} "
            f"(missing_d={len(missing_d)}, missing_a={len(missing_a)}, stocks={stocks_on_asof}, members={member_counts}, idx={idx_latest})"
        )

    # Atomic swap with rollback.
    shutil.rmtree(old_dir, ignore_errors=True)
    if live.exists():
        live.rename(old_dir)
    try:
        new_dir.rename(live)
    except OSError:
        if old_dir.exists():
            old_dir.rename(live)
        raise
    shutil.rmtree(old_dir, ignore_errors=True)

    release = {
        "release_tag": f"tushare-{asof}",
        "target_trade_date": asof,
        "source": "xunxiaotong-tushare",
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "days": n_days,
        "stocks": n_stocks,
        "stocks_on_asof": stocks_on_asof,
        "members": member_counts,
    }
    if target_dir is None:
        _atomic_write_text(json.dumps(release, indent=1) + "\n", paper / "release.json")
    if emit_manifest:
        arts = [{"path": live, "rows": stocks_on_asof}]
        if target_dir is None:
            arts.append({"path": paper / "release.json"})
        em.write_manifest(
            root,
            dataset="cn-qlib",
            layer="silver",
            asof=asof,
            source="cn_tushare/{daily,adj_factor,index_daily,index_weight,trade_cal}",
            artifacts=arts,
            checks=checks,
            meta={"days": n_days, "stocks": n_stocks, "stocks_on_asof": stocks_on_asof, "members": member_counts},
        )
    return release


def build_sectors(data_root: Path, asof: str, *, min_rows: int = 5000, emit_manifest: bool = True) -> dict[str, Any]:
    """Translate `cn_tushare/sw_members.parquet` (SW2021) into `cn_paper/sectors.parquet` with legacy columns."""
    root = Path(data_root)
    src = root / "cn_tushare" / "sw_members.parquet"
    if not src.is_file():
        raise em.ContractError(f"missing {src}: run bronze-cn-tushare --step reference first")
    sw = pd.read_parquet(src)
    unknown = sorted(set(sw["l1_code"].astype(str)) - set(SW2021_L1_PREFIX))
    if unknown:
        raise em.ContractError(f"unmapped Shenwan L1 codes in sw_members.parquet: {unknown}")
    out = pd.DataFrame({
        "symbol": sw["ts_code"].astype(str).str[:6],
        "start_date": sw["in_date"].astype(str).map(_fmt_date),
        "industry_code": sw["l1_code"].astype(str).map(SW2021_L1_PREFIX) + "0000",
        "update_time": asof,
        "l1_code": sw["l1_code"].astype(str),
        "l1_name": sw["l1_name"].astype(str),
        "out_date": sw["out_date"].astype("string").map(lambda v: _fmt_date(v) if pd.notna(v) and str(v).strip() else None),
    }).drop_duplicates(["symbol", "start_date", "industry_code"], keep="last").sort_values(["symbol", "start_date"])
    # Check active CSI 300+500 coverage if index_weight is present.
    csi_ok = True
    w_path = root / "cn_tushare" / "index_weight.parquet"
    if w_path.is_file():
        w = pd.read_parquet(w_path)
        w = w[w["index_code"].isin(("000300.SH", "000905.SH")) & (w["trade_date"].astype(str) <= asof.replace("-", ""))]
        if not w.empty:
            latest = w["trade_date"].astype(str).max()
            mem = set(w[w["trade_date"].astype(str) == latest]["con_code"].astype(str).str[:6])
            active = set(sw.loc[sw["out_date"].astype("string").str.strip().pipe(lambda s: s.isna() | (s == "") | (s > asof.replace("-", ""))), "ts_code"].astype(str).str[:6])
            csi_ok = len(mem - active) == 0
    checks = {
        "min_rows": len(out) >= min_rows,
        "all_l1_mapped": not unknown,
        "csi_members_covered": csi_ok,
    }
    if not all(checks.values()):
        raise em.ContractError(f"cn-sectors ({asof}) failed DQ checks: {checks} (rows={len(out)})")
    dest = root / "cn_paper" / "sectors.parquet"
    _atomic_write_parquet(out, dest)
    if emit_manifest:
        em.write_manifest(
            root,
            dataset="cn-sectors",
            layer="silver",
            asof=asof,
            source="cn_tushare/sw_members.parquet",
            artifacts=[{"path": dest, "rows": len(out)}],
            checks=checks,
        )
    return {"rows": len(out), "l1_sectors": int(out["l1_code"].nunique())}


def _latest_hk_day(root: Path, asof_ymd: str) -> str:
    """Latest open HKEX trading date <= `asof_ymd` from `cn_tushare/hk_tradecal.parquet`, else `asof_ymd`."""
    cal_path = root / "cn_tushare" / "hk_tradecal.parquet"
    if not cal_path.is_file():
        return _fmt_date(asof_ymd)
    cal = pd.read_parquet(cal_path)
    days = sorted(cal.loc[(cal["is_open"].astype(int) == 1) & (cal["cal_date"].astype(str) <= asof_ymd), "cal_date"].astype(str).unique())
    return _fmt_date(days[-1]) if days else _fmt_date(asof_ymd)


def merge_hk_prices(data_root: Path, asof: str, *, min_fresh_ratio: float = 0.95, emit_manifest: bool = True) -> dict[str, Any]:
    """Merge immutable historical base `cn_flows/h_price` with incremental `cn_tushare/hk_daily` into `cn_paper/h_price`."""
    root = Path(data_root)
    match_path = root / "cn_flows" / "ah_match.parquet"
    if not match_path.is_file():
        raise em.ContractError(f"missing {match_path}: run legacy-cn-hk first")
    pairs = pd.read_parquet(match_path).dropna(subset=["h", "a"])
    hk_codes = sorted(set(pairs["h"].astype(str).str.zfill(5)))
    asof_ymd = asof.replace("-", "")
    hk_target = _latest_hk_day(root, asof_ymd)

    # Load incremental Tushare hk_daily files once (O(days), not O(stocks * days)).
    ts_dir = root / "cn_tushare" / "hk_daily"
    ts_files = sorted(p for p in ts_dir.glob("*.parquet") if p.stem <= asof_ymd) if ts_dir.is_dir() else []
    by_h: dict[str, list[pd.DataFrame]] = {}
    want = {f"{h}.HK" for h in hk_codes}
    for p in ts_files:
        df = pd.read_parquet(p)
        sub = df[df["ts_code"].astype(str).isin(want)]
        if sub.empty:
            continue
        sub = pd.DataFrame({
            "date": sub["trade_date"].astype(str).map(_fmt_date),
            "open": pd.to_numeric(sub["open"], errors="coerce"),
            "high": pd.to_numeric(sub["high"], errors="coerce"),
            "low": pd.to_numeric(sub["low"], errors="coerce"),
            "close": pd.to_numeric(sub["close"], errors="coerce"),
            "volume": pd.to_numeric(sub["vol"], errors="coerce"),
            "amount": pd.to_numeric(sub["amount"], errors="coerce"),
            "_h": sub["ts_code"].astype(str).str[:5],
        })
        for h, g in sub.groupby("_h"):
            by_h.setdefault(h, []).append(g.drop(columns="_h"))

    base_dir = root / "cn_flows" / "h_price"
    out_dir = root / "cn_paper" / "h_price"
    out_dir.mkdir(parents=True, exist_ok=True)
    fresh_active, active_total, written = 0, 0, 0
    for h in hk_codes:
        parts = []
        base_f = base_dir / f"{h}.parquet"
        if base_f.is_file():
            b = pd.read_parquet(base_f)
            b["date"] = b["date"].astype(str).str[:10]
            parts.append(b[["date", "open", "high", "low", "close", "volume", "amount"]])
        if h in by_h:
            parts.extend(by_h[h])
        if not parts:
            continue
        merged = pd.concat(parts, ignore_index=True).drop_duplicates("date", keep="first").sort_values("date").reset_index(drop=True)
        _atomic_write_parquet(merged, out_dir / f"{h}.parquet")
        written += 1
        if h not in LEFT_HK:
            active_total += 1
            if merged["date"].iloc[-1] >= hk_target:
                fresh_active += 1

    ratio = (fresh_active / active_total) if active_total else 0.0
    checks = {
        "pairs_written": written > 0,
        "active_pairs_fresh": ratio >= min_fresh_ratio,
    }
    if not all(checks.values()):
        raise em.ContractError(
            f"cn-hk ({asof}, HK target {hk_target}) failed DQ checks: {fresh_active}/{active_total} active pairs reach {hk_target} ({ratio:.1%} < {min_fresh_ratio:.0%})"
        )
    if emit_manifest:
        em.write_manifest(
            root,
            dataset="cn-hk",
            layer="silver",
            asof=asof,
            source="cn_flows/h_price + cn_tushare/hk_daily",
            artifacts=[{"path": out_dir, "rows": written}],
            checks=checks,
            meta={"written": written, "active_total": active_total, "fresh_active": fresh_active, "hk_target": hk_target, "hk_daily_files": len(ts_files)},
        )
    return {"written": written, "active_total": active_total, "fresh_active": fresh_active, "hk_target": hk_target}


def extract_values(data_root: Path, asof: str, *, min_rows: int = 5000, emit_manifest: bool = True) -> dict[str, Any]:
    """Save `cn_paper/values/<YYYYMMDD>.parquet` once from `cn_tushare/daily_basic/<YYYYMMDD>.parquet`."""
    root = Path(data_root)
    asof_ymd = asof.replace("-", "")
    dest = root / "cn_paper" / "values" / f"{asof_ymd}.parquet"
    if dest.is_file():
        existing = pd.read_parquet(dest)
        checks = {
            "min_rows": len(existing) >= min_rows,
            "no_dupes": not existing.index.duplicated().any(),
            "positive_close": bool((pd.to_numeric(existing["close"], errors="coerce").dropna() > 0).all()),
        }
        if emit_manifest:
            em.write_manifest(
                root,
                dataset="cn-values",
                layer="silver",
                asof=asof,
                source="cn_paper/values (existing immutable snapshot)",
                artifacts=[{"path": dest, "rows": len(existing)}],
                checks=checks,
            )
        return {"rows": len(existing), "reused": True}

    src = root / "cn_tushare" / "daily_basic" / f"{asof_ymd}.parquet"
    if not src.is_file():
        raise em.ContractError(f"missing {src}: run bronze-cn-tushare --step daily-basic first")
    db = pd.read_parquet(src, columns=["ts_code", "pb", "close"])
    idx = db["ts_code"].astype(str).str[-2:] + db["ts_code"].astype(str).str[:6]
    out = pd.DataFrame({"pb": pd.to_numeric(db["pb"], errors="coerce").to_numpy(float),
                        "close": pd.to_numeric(db["close"], errors="coerce").to_numpy(float)}, index=idx)
    out.index.name = "SECUCODE"
    checks = {
        "min_rows": len(out) >= min_rows,
        "no_dupes": not out.index.duplicated().any(),
        "positive_close": bool((out["close"].dropna() > 0).all()),
    }
    if not all(checks.values()):
        raise em.ContractError(f"cn-values ({asof}) failed DQ checks: {checks} (rows={len(out)})")
    _atomic_write_df(out, dest)
    if emit_manifest:
        em.write_manifest(
            root,
            dataset="cn-values",
            layer="silver",
            asof=asof,
            source=f"cn_tushare/daily_basic/{asof_ymd}.parquet",
            artifacts=[{"path": dest, "rows": len(out)}],
            checks=checks,
        )
    return {"rows": len(out), "reused": False}
