"""The long Tushare backfill, run in chunks through the ordinary jobs, so that it keeps the pipeline's rules:

- **one China job at a time:** every chunk is `run.py <job> --step <step>`, under the shared lock; a chunk that finds the
  lock taken waits 10 minutes and asks again;
- **the speed limit:** one caller, paced by `ts()` (<= 18 calls a minute, 429 Retry-After honoured);
- **the job desk comes first:** no chunk while one of the desk's China jobs runs, tries again within the chunk and an hour,
  or is about to start because the jobs before it are done (the desk's jobs.sqlite, read-only); when that cannot be read,
  no chunk while a month-end record is due (`lottery_due.py` says DUE);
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
DESK_DB = Path.home() / "sophie-code-cache" / "jobs" / "jobs.sqlite"  # SOPHIE's job desk (the default SOPHIE_HOME)
SECS_PER_CALL = 4.0  # 3.3 s pacing plus the answer
RECENT_DAYS = 60     # the first pass: this many of the newest missing days of every chunked feed

FROM_2005 = {"CN_TUSHARE_START": "20050101"}  # only the prices: nothing else needs history before 2015 (the user's call, 2027-01-01)
# (job, step, settings, days a chunk: 0 = one run, calls a day for the time estimate)
PLAN = [
    ("bronze-cn-tushare", "stock-basic", {}, 0, 3),
    ("bronze-cn-tushare-ext", "vip-statements", {"CN_TUSHARE_VIP_START": "2004-03-31"}, 0, 600),
    ("bronze-cn-tushare-ext", "cyq-perf", {}, 500, 1),   # short (from 2018) and new: before the long price history
    ("bronze-cn-tushare", "daily-prices", FROM_2005, 250, 2),
    ("bronze-cn-tushare", "daily-basic", {}, 500, 1),  # with the two above: all that silver-cn-factors needs (from 2015)
    ("bronze-cn-tushare", "stk-limit", {}, 500, 1),
    ("bronze-cn-tushare", "margin-detail", {}, 500, 1),
    ("bronze-cn-tushare-ext", "report-rc", {}, 500, 1),
    ("bronze-cn-tushare-ext", "share-float", {}, 500, 1),
    ("bronze-cn-tushare-ext", "cb-market", {}, 500, 1),
    ("bronze-cn-tushare-ext", "top-list", {}, 500, 1),
    ("bronze-cn-tushare", "sw-index", {}, 250, 2),  # last: two calls a day, the largest (the user's call, 2027-01-01: from 2015, not 2005)
    # Tushare's pre-built chart signals, the cheapest and most new first: cyq_perf is 3.9 s a day and only from
    # 2018-01-02 (2.4 h in all), stk_nineturn 5.2 s a day (7.7 h), and stk_factor_pro ~40 s a day because the relay
    # builds all 261 columns per answer (15 days a chunk is ~10 min under the lock; ~59 h for 5,343 days).
    ("bronze-cn-tushare-ext", "stk-nineturn", {}, 500, 1),
    ("bronze-cn-tushare-ext", "stk-factor-pro", {}, 15, 10),
]
# Only when named with --only (the user's call, 2027-01-01): stk_factor_pro is 74 indicators we can compute from daily and
# adj_factor (~59 h of the relay for nothing new); stk_nineturn waits for idea 87's first check.
ON_DEMAND = {"stk-factor-pro", "stk-nineturn"}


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


def desk_busy(minutes: float, now: dt.datetime | None = None) -> str | None:
    """Why a chunk of about `minutes` would get in the way of SOPHIE's job desk (its China jobs need the lock and the key),
    or "" when it would not; None when the desk's record cannot be read. A read-only look at jobs.sqlite: a China job
    running, one trying again within the chunk and an hour, or one whose jobs before it are done (it starts at once)."""
    import sqlite3

    now = now or dt.datetime.now(dt.timezone.utc)
    try:
        db = sqlite3.connect(f"file:{DESK_DB.as_posix()}?mode=ro", uri=True, timeout=10)
        db.row_factory = sqlite3.Row
        rows = [dict(r) for r in db.execute(
            "SELECT * FROM due WHERE (job LIKE 'china-%' OR job LIKE 'bronze-cn-%' OR job LIKE 'silver-cn-%' OR job LIKE 'strat-cn-%' OR job LIKE 'legacy-cn-%')"
            " AND status IN ('waiting', 'running') ORDER BY id"
        )]
        newest = {(r["job"], r["asof"]): r["status"] for r in db.execute(
            "SELECT job, asof, status FROM due WHERE (job LIKE 'china-%' OR job LIKE 'bronze-cn-%' OR job LIKE 'silver-cn-%' OR job LIKE 'strat-cn-%' OR job LIKE 'legacy-cn-%')"
            " ORDER BY id"
        )}
        db.close()
    except sqlite3.Error:
        return None
    soon = now + dt.timedelta(minutes=minutes + 60)
    if ahead := scheduled_soon(soon, now):
        return ahead
    for r in rows:
        if r["status"] == "running":
            return f"{r['job']} is running for {r['asof']}"
        if r["next_try"]:
            at = dt.datetime.fromisoformat(r["next_try"])
            if at <= soon:
                return f"{r['job']} tries again at {at.astimezone():%H:%M}"
            continue
        reason = r["reason"] or ""
        up = reason.removeprefix("waiting for ").split(" ")[0]
        if not reason.startswith("waiting for ") or newest.get((up, r["asof"])) in ("ok", "running"):
            return f"{r['job']} is about to start for {r['asof']}"
    return ""


def scheduled_soon(soon: dt.datetime, now: dt.datetime, home: Path | None = None) -> str:
    """A scheduled desk job that takes the China lock and comes due before `soon`: the desk adds its day only when it is
    due, so the record alone cannot show it, and a chunk started before would hold the lock it needs (three Saturday
    legacy jobs failed that way on 2027-01-02). "" when none, or when the desk's jobs cannot be read."""
    if str(REPO) not in sys.path:
        sys.path.insert(0, str(REPO))
    try:
        from jobdesk import calendars, spec

        jobs = spec.load(home or DESK_DB.parents[1])
    except Exception:  # noqa: BLE001 - no schedule to read: the record check still holds
        return ""
    for job in jobs.values():
        if job.scheduled and "china-data" in job.locks and not job.hold:
            found = calendars.next_fire(job, now)
            if found and found[0] <= soon:
                return f"{job.name} is due at {found[0].astimezone():%H:%M}"
    return ""


def wait_for_desk(minutes: float) -> None:
    """Keep out of the way of the desk's China jobs; without the desk's record, of any month-end record still due."""
    while True:
        why = desk_busy(minutes)
        if why is None:
            why = "a month-end record is due and the job desk cannot be read" if record_due() else ""
        if not why:
            return
        say(f"waiting 15 min: {why} (the next chunk takes ~{minutes:.0f} min)")
        time.sleep(900)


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
    ap.add_argument("--only", default="", metavar="STEPS",
                    help="comma-separated step names: run just those (e.g. stk-factor-pro,cyq-perf,stk-nineturn)")
    a = ap.parse_args(argv)
    plan = [p for p in PLAN if p[1] in a.only.split(",")] if a.only else [p for p in PLAN if p[1] not in ON_DEMAND]
    if a.only and not plan:
        ap.error(f"no step of the plan is named {a.only}")
    if a.dry_run:
        if not a.only:
            print(f"first: the newest {RECENT_DAYS} missing days of " + ", ".join(p[1] for p in plan if p[3]))
        for job, step, env, days, per in plan:
            print(f"{job} --step {step} {env or ''} {'chunks of ' + str(days) + ' days' if days else 'one run'}")
        return 0
    say("backfill starts" + (f" (only {a.only})" if a.only else ""))
    # First the newest RECENT_DAYS of every chunked feed, so each one is current before the long history (the user's
    # call, 2027-01-01): a chunk takes the newest missing days first, but one feed at a time, so a feed late in the plan
    # would otherwise have nothing recent for days.
    passes = [[(job, step, env, min(days, RECENT_DAYS), per, True) for job, step, env, days, per in plan if days]] if not a.only else []
    for job, step, env, days, per, once in [*(x for ps in passes for x in ps), *((*p, False) for p in plan)]:
        tries = 0
        while True:
            minutes = (days or 1) * per * SECS_PER_CALL / 60
            wait_for_desk(minutes)
            t0 = time.monotonic()
            ok, summary = run_chunk(job, step, env, days)
            say(f"{job} {step}{' (newest ' + str(days) + ' days)' if once else ''}: {summary} ({(time.monotonic() - t0) / 60:.0f} min)")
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
            if once or finished(summary, days):
                break
    say("backfill finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
