"""Add `underlying_price` to every day of the unified SPX chain archive.

The archive stored no spot, so every reader had to join an SPX close by date, and a day without one (a
stale feature file, a late price ETL) silently vanished from backtests. The right spot is the one each
source's IV and greeks were computed with, so price and greeks stay consistent:

| source              | underlying_price                                                         |
|---------------------|--------------------------------------------------------------------------|
| optionsdx           | the raw files' UNDERLYING_LAST at the day's last quote time (the S the    |
|                     | re-derivation solved IV with)                                            |
| thetadata_backfill  | the SPX close backfill.fetch_spx_spot_history gave the IV solve          |
| cboe_live           | Cboe's spot at capture, as the ETL stored it in spx_option_snapshot.spot |

    # 1. read the spots (OptionsDX needs the raw .7z archives and the research repo's venv for py7zr)
    F:\\workspace\\sophie-option-research\\.venv\\Scripts\\python.exe spx-option-snapshot\\add_underlying_price.py spots
    # 2. write the column into every archive day (atomic per file; safe to re-run)
    poetry run python spx-option-snapshot/add_underlying_price.py apply

Spots are cached in data/spx_chain_sync/spots/<source>.parquet (date, underlying_price), so `apply`
needs neither the archives nor the network. New days get the column from their writers directly.
"""

import argparse
import logging
import os
import pathlib
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor
from datetime import date

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE))
sys.stdout.reconfigure(encoding="utf-8")

import pandas as pd  # noqa: E402

SPOTS = ROOT / "data" / "spx_chain_sync" / "spots"
UNIFIED = ROOT / "data" / "spx_chain_unified"
OPTIONSDX_ARCHIVES = pathlib.Path(r"F:\workspace\sophie-option-research\spx option")
log = logging.getLogger("add_underlying_price")


# ---- spots ---------------------------------------------------------------------------------------

def _optionsdx_archive_spots(archive: str) -> pd.DataFrame:
    """date -> UNDERLYING_LAST at the last quote time, for one .7z archive (runs in a worker)."""
    import py7zr  # not convert_optionsdx_unified: importing it opens that script's log file in every worker

    frames = []
    with tempfile.TemporaryDirectory() as tmp:
        with py7zr.SevenZipFile(archive) as zf:
            zf.extractall(tmp)
        for f in sorted(pathlib.Path(tmp).rglob("*")):
            if f.suffix.lower() not in (".csv", ".txt"):
                continue
            df = pd.read_csv(f, low_memory=False)
            df.columns = [c.strip().strip("[]").strip() for c in df.columns]  # " [QUOTE_DATE]" -> "QUOTE_DATE"
            if "QUOTE_TIME_HOURS" in df.columns:  # same last-snapshot rule as the converter
                df = df[df["QUOTE_TIME_HOURS"] == df.groupby("QUOTE_DATE")["QUOTE_TIME_HOURS"].transform("max")]
            df["date"] = pd.to_datetime(df["QUOTE_DATE"].astype(str).str.strip()).dt.date
            s = pd.to_numeric(df["UNDERLYING_LAST"], errors="coerce")
            frames.append(pd.DataFrame({"date": df["date"], "s": s})[s > 0])
    x = pd.concat(frames)
    g = x.groupby("date")["s"]
    return pd.DataFrame({"underlying_price": g.median(), "spread": g.max() - g.min()}).reset_index()


def optionsdx_spots(workers: int = 4) -> pd.DataFrame:
    archives = sorted(str(p) for p in OPTIONSDX_ARCHIVES.glob("*.7z"))
    with ProcessPoolExecutor(workers) as pool:
        parts = list(pool.map(_optionsdx_archive_spots, archives))
    out = pd.concat(parts).groupby("date", as_index=False).agg(underlying_price=("underlying_price", "median"),
                                                               spread=("spread", "max"))
    log.info("optionsdx: %d days from %d archives; largest within-day spread of UNDERLYING_LAST %.4f",
             len(out), len(archives), out["spread"].max())
    return out[["date", "underlying_price"]]


def thetadata_spots() -> pd.DataFrame:
    import backfill

    m = backfill.fetch_spx_spot_history("2024-01-02", "2026-12-31")
    return pd.DataFrame({"date": list(m), "underlying_price": list(m.values())})


def live_spots() -> pd.DataFrame:
    from src.tools.api_db import get_db_connection

    conn = get_db_connection()
    try:
        return pd.read_sql("SELECT biz_date AS date, spot AS underlying_price FROM spx_option_snapshot "
                           "WHERE spot IS NOT NULL ORDER BY biz_date", conn)
    finally:
        conn.close()


SOURCES = {"optionsdx": optionsdx_spots, "thetadata_backfill": thetadata_spots, "cboe_live": live_spots}


def read_spots(source: str) -> dict:
    df = pd.read_parquet(SPOTS / f"{source}.parquet")
    return {pd.Timestamp(d).date(): float(v) for d, v in zip(df["date"], df["underlying_price"])}


# ---- apply ---------------------------------------------------------------------------------------

def apply() -> dict:
    from src.tools.spx_chain_schema import CANONICAL_COLUMNS, write_canonical_frame

    spots = {s: read_spots(s) for s in SOURCES if (SPOTS / f"{s}.parquet").exists()}
    report = {"written": 0, "already": 0, "no_spot": []}
    for f in sorted(UNIFIED.glob("year=*/month=*/day=*/chain.parquet")):
        df = pd.read_parquet(f)
        if "underlying_price" in df.columns and df["underlying_price"].notna().all():
            report["already"] += 1
            continue
        d = df["biz_date"].iloc[0]
        d = d if isinstance(d, date) else pd.Timestamp(d).date()
        s = spots.get(str(df["source"].iloc[0]), {}).get(d)
        if s is None:
            report["no_spot"].append(f"{d} ({df['source'].iloc[0]})")
            continue
        df["underlying_price"] = s
        write_canonical_frame(d, df[CANONICAL_COLUMNS], UNIFIED)
        report["written"] += 1
    return report


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("step", choices=["spots", "apply"])
    ap.add_argument("--source", choices=list(SOURCES), action="append", help="spots: only these sources")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if a.step == "spots":
        SPOTS.mkdir(parents=True, exist_ok=True)
        for name in a.source or list(SOURCES):
            df = SOURCES[name]()
            df.to_parquet(SPOTS / f"{name}.parquet", index=False)
            log.info("%s: %d days, %s .. %s", name, len(df), df["date"].min(), df["date"].max())
        return 0
    r = apply()
    print(f"written {r['written']}, already had it {r['already']}, no spot {len(r['no_spot'])}: {r['no_spot'][:20]}")
    return 0 if not r["no_spot"] else 1


if __name__ == "__main__":
    sys.exit(main())
