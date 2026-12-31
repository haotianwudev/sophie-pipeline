"""The long Tushare backfill, run in chunks through the ordinary jobs, so that it keeps the pipeline's rules:

- **one China job at a time:** every chunk is `run.py <job> --step <step>`, under the shared lock; a chunk that finds the
  lock taken waits 10 minutes and asks again;
- **the speed limit:** one caller, paced by `ts()` (<= 18 calls a minute, 429 Retry-After honoured);
- **the month-end task comes first:** while a month-end record is due (`lottery_due.py` says DUE), no chunk runs within
  10 minutes before a slot of `sophie-china-month-end` (04, 08, 12, 16, 20 New York time) or 45 minutes after it;
- **a refusal is not repeated at once:** a chunk that stops for any other reason is tried once more after 30 minutes;
  a second stop ends the backfill.

Each day and quarter is its own file and a saved file is never asked for again, so the backfill can be stopped (Ctrl+C
between chunks, or killed: then delete data/china_data/running.lock) and started again; it goes on where it stopped.

    uv run python china-data/backfill.py            # the whole plan below
    uv run python china-data/backfill.py --dry-run  # the plan, asks nothing
Log: data/china_data/backfill.log.
"""

import argparse
import datetime as dt
import os
import re
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PY = REPO / ".venv" / "Scripts" / "python.exe"
DUE = Path("F:/workspace/quant-wiki/strategies/china/lottery_veto/lottery_due.py")
LOG = REPO / "data" / "china_data" / "backfill.log"
SLOTS = (4, 8, 12, 16, 20)  # sophie-china-month-end, New York time
BEFORE, AFTER = 10, 45  # minutes kept free around a slot while a record is due
SECS_PER_CALL = 4.0  # 3.3 s pacing plus the answer

FROM_2005 = {"CN_TUSHARE_START": "20050101"}
# (job, step, settings, days a chunk: 0 = one run, calls a day for the time estimate)
PLAN = [
    ("china-tushare", "stock-basic", {}, 0, 3),
    ("china-tushare-factors", "vip-statements", {"CN_TUSHARE_VIP_START": "2004-03-31"}, 0, 600),
    ("china-tushare", "daily-prices", FROM_2005, 250, 2),
    ("china-tushare", "daily-basic", FROM_2005, 500, 1),  # with the two above: all that china-factors needs
    ("china-tushare", "sw-index", FROM_2005, 250, 2),
    ("china-tushare", "stk-limit", {}, 500, 1),
    ("china-tushare", "margin-detail", {}, 500, 1),
    ("china-tushare-factors", "report-rc", {}, 500, 1),
    ("china-tushare-factors", "share-float", {}, 500, 1),
    ("china-tushare-factors", "cb-market", {}, 500, 1),
    ("china-tushare-factors", "top-list", {}, 500, 1),
]


def say(msg: str) -> None:
    line = f"{dt.datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    print(line, flush=True)
    LOG.parent.mkdir(parents=True, exist_ok=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def record_due() -> bool:
    try:
        out = subprocess.run([str(PY), str(DUE)], capture_output=True, text=True, timeout=120, encoding="utf-8").stdout
    except Exception as e:  # noqa: BLE001 - unknown: keep the slots free
        say(f"lottery_due failed ({type(e).__name__}): keeping the slots free")
        return True
    return out.startswith("DUE")


def wait_for_slot(minutes: float) -> None:
    """Sleep until a chunk of about `minutes` ends at least BEFORE minutes before the next slot, and starts at least
    AFTER minutes after the last one; only while a month-end record is due."""
    while True:
        now = dt.datetime.now()
        days = [now.date() + dt.timedelta(days=k) for k in (-1, 0, 1)]
        slots = [dt.datetime.combine(d, dt.time(h)) for d in days for h in SLOTS]
        last = max(s for s in slots if s <= now)
        nxt = min(s for s in slots if s > now)
        free = now >= last + dt.timedelta(minutes=AFTER) and now + dt.timedelta(minutes=minutes + BEFORE) <= nxt
        if free or not record_due():
            return
        until = last + dt.timedelta(minutes=AFTER) if now < last + dt.timedelta(minutes=AFTER) else nxt + dt.timedelta(minutes=AFTER)
        say(f"a month-end record is due: waiting until {until:%H:%M} (chunk of ~{minutes:.0f} min, next slot {nxt:%H:%M})")
        time.sleep(max(60.0, (until - now).total_seconds()))


def run_chunk(job: str, step: str, env: dict, days: int) -> tuple[bool, str]:
    e = {**os.environ, **env, "PYTHONIOENCODING": "utf-8"}
    if days:
        e["CN_TUSHARE_DAYS"] = str(days)
    p = subprocess.run([str(PY), "china-data/run.py", job, "--step", step], cwd=REPO, env=e, capture_output=True,
                       text=True, encoding="utf-8")
    last = [x for x in p.stdout.strip().splitlines() if x.startswith(("OK", "NOT FINISHED"))]
    return p.returncode == 0, (last[-1] if last else (p.stdout + p.stderr).strip()[-400:])


def finished(summary: str, days: int) -> bool:
    """A chunked step is done when a chunk saves nothing (no day missing, or only days the site has no rows for)."""
    if not days:
        return True
    got = [(int(a), int(b)) for a, b in re.findall(r"(\d+) new days of (\d+) missing", summary)]
    return bool(got) and all(a == 0 for a, _ in got)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    if a.dry_run:
        for job, step, env, days, per in PLAN:
            print(f"{job} --step {step} {env or ''} {'chunks of ' + str(days) + ' days' if days else 'one run'}")
        return 0
    say("backfill starts")
    for job, step, env, days, per in PLAN:
        tries = 0
        while True:
            minutes = (days or 1) * per * SECS_PER_CALL / 60
            wait_for_slot(minutes)
            t0 = time.monotonic()
            ok, summary = run_chunk(job, step, env, days)
            say(f"{job} {step}: {summary} ({(time.monotonic() - t0) / 60:.0f} min)")
            if not ok and "another China job" in summary:
                time.sleep(600)
                continue
            if not ok:
                tries += 1
                if tries >= 2:
                    say(f"stopped twice at {job} {step}: the backfill ends here; start it again later")
                    return 1
                time.sleep(1800)
                continue
            tries = 0
            if finished(summary, days):
                break
    say("backfill finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
