"""Repair individual days of the unified SPX chain archive from ThetaData's EOD history.

For sessions the live Cboe capture missed (capture gaps) or captured after Cboe cleared its quotes
(13:00 ET half days captured at 17:00 ET), ThetaData still has the end-of-day chain (~17:20 ET
snapshot). This reuses the gap backfill unchanged (backfill.download_raw_chains /
process_backfill, IV and greeks solved locally) and its reshape (reshape_backfill_to_unified),
pointed at a separate work folder, then publishes only the requested days:

    poetry run python spx-option-snapshot/repair_from_theta.py 2026-10-30 2026-11-27 2026-11-30 2026-12-24
    poetry run python spx-option-snapshot/repair_from_theta.py --from-sync-status   # the days the last sync flagged

Needs the ThetaData Terminal on localhost:25503 (see the spx-option-backfill skill). Writes nothing to
Postgres. Repaired days carry source='thetadata_backfill', and the live sync (src/tools/spx_chain_sync.py)
leaves them alone from then on.

The work folder is data/spx_chain_repair/<first>_<last>/, never data/raw_theta/: the backfill's
skip-if-exists check trusts any file already named for an expiration, and data/raw_theta/ holds files for
the same expirations covering only dates up to 2026-08-20.
"""

import argparse
import json
import logging
import pathlib
import sys
from datetime import date

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE))
sys.stdout.reconfigure(encoding="utf-8")

import pandas as pd  # noqa: E402

import backfill  # noqa: E402
import reshape_backfill_to_unified as reshape  # noqa: E402
from src.tools import spx_chain_sync as sync  # noqa: E402

WORK = ROOT / "data" / "spx_chain_repair"
MAX_EXPIRATION = "2035-12-31"  # the live chain lists LEAPS to 2032; keep the whole chain like the capture does


def repair_days(days: list[date], max_expiration: str = MAX_EXPIRATION) -> dict:
    """Download, solve and publish each day; returns {day: rows published or the reason it was not}."""
    days = sorted(set(days))
    work = WORK / f"{days[0].isoformat()}_{days[-1].isoformat()}"
    backfill.RAW_DATA_DIR = work / "raw_theta"
    backfill.ARCHIVE_DIR = work / "archive"

    # one request per (root, expiration) covers the whole window; rows of days in between are ignored
    backfill.download_raw_chains(days[0].isoformat(), days[-1].isoformat(), max_expiration=max_expiration)

    spots = backfill.fetch_spx_spot_history(days[0].isoformat(), days[-1].isoformat())
    out: dict = {}
    for d in days:
        backfill.process_backfill(d.isoformat(), d.isoformat(), dry_run=True)  # dry_run: no Postgres
        src = backfill.ARCHIVE_DIR / f"year={d.year}" / f"month={d.month:02d}" / f"day={d.day:02d}" / "chain.parquet"
        if not src.exists():
            out[d.isoformat()] = "not produced (no ThetaData rows or no spot for that day)"
            continue
        reshape.OUT_ROOT = work / "unified"
        reshape.reshape_one(src, spots.get(d))
        staged = pd.read_parquet(work / "unified" / src.relative_to(backfill.ARCHIVE_DIR))
        problems = sync.validate_day(staged, d)
        if problems:
            out[d.isoformat()] = "not published: " + "; ".join(problems)
            continue
        reshape.OUT_ROOT = sync.UNIFIED
        out[d.isoformat()] = reshape.reshape_one(src, spots.get(d))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("days", nargs="*", help="YYYY-MM-DD")
    ap.add_argument("--from-sync-status", action="store_true",
                    help="repair the capture gaps and quarantined days of the last sync")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    days = [date.fromisoformat(d) for d in a.days]
    if a.from_sync_status:
        st = sync.last_status()
        days += [date.fromisoformat(d) for d in (st.get("capture_gaps") or []) + list(st.get("quarantined", {}))]
    if not days:
        ap.error("no days given and the last sync flagged none")
    result = repair_days(days)
    print(json.dumps(result, indent=2))
    return 0 if all(isinstance(v, int) for v in result.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
