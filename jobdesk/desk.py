"""The desk: it starts what is due, in order, and watches it to the end. One desk per SOPHIE home runs (a lock): the service
`python -m jobdesk serve` in sophie-pipeline, started at logon; another waits to take over.

APScheduler keeps the time: each job's trigger calls `release`, which writes the days that came due into the record, and
every few seconds `tick` moves the record forward. All state is in the record, never in memory, so a restart goes on where the
last one stopped: a day is never run twice, and a run that was under way is picked up again."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jobdesk.util import atomic_write, drop_lock, hold_lock
from jobdesk import calendars, spec
from jobdesk.spec import Job, JobError
from jobdesk.store import OPEN, Store, add_due, event, moment, put, stamp

WORKER = Path(__file__).resolve().parent / "worker.py"
TICK = 3                          # seconds
ON_TIME = timedelta(minutes=10)   # later than this, a day was missed and is being caught up
MOST_MISSED = 31                  # days caught up or listed after a long break
KEEP_LOGS = 90 * 86400            # seconds; the record itself is kept for good
BORN = timedelta(seconds=30)      # a worker has this long to take its lock


def spawn(store: Store, run: int) -> None:
    """Start the worker on its own: closing this window, or SOPHIE, does not end it."""
    from jobdesk.util import clean_env

    cmd = [sys.executable, "-I", str(WORKER), str(store.runs_folder), str(run)]
    how = {"env": clean_env(), "stdin": subprocess.DEVNULL, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL, "cwd": store.runs_folder}
    if os.name != "nt":
        subprocess.Popen(cmd, start_new_session=True, **how)
        return
    # Its own hidden console, so neither it nor the job opens a window or dies with this one. Out of the job object that `uv
    # run` or a terminal may put SOPHIE in, where that is allowed.
    flags = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
    try:
        subprocess.Popen(cmd, creationflags=flags | subprocess.CREATE_BREAKAWAY_FROM_JOB, **how)
    except OSError:
        subprocess.Popen(cmd, creationflags=flags, **how)


def alive(store: Store, run: int) -> bool:
    """Whether the worker still holds its lock."""
    fh = hold_lock(store.file(run, "lock"), store.file(run, "lock"))
    if fh is None:
        return True
    drop_lock(fh)
    return False


def fill(text: str, asof: str) -> str:
    return text.replace("{date}", asof).replace("{yyyymmdd}", asof.replace("-", ""))


class Desk:
    def __init__(self, home: Path, notify=lambda text: None, clock=lambda: datetime.now(timezone.utc), spawn=spawn, alive=alive) -> None:
        self.home, self.store = Path(home), Store(home)
        self.notify, self.clock, self.spawn, self.alive = notify, clock, spawn, alive
        self.jobs: dict[str, Job] = {}
        self._text: str | None = None    # jobs.json as last read
        self._lock = threading.RLock()
        self._held = None
        self._scheduler = None
        self._todo: set[str] = set()     # jobs whose schedule must be looked at; kept until that worked
        self._said: list[str] = []       # alerts of this step, sent once the record is written

    # ---- running ---------------------------------------------------------------------------------------------

    @property
    def lock_file(self) -> Path:
        return self.store.folder / "desk.lock"

    def start(self) -> bool:
        """Take the desk and run it; False when another desk has it."""
        self._held = hold_lock(self.lock_file, self.lock_file)
        if self._held is None:
            return False
        from apscheduler.schedulers.background import BackgroundScheduler

        log = logging.getLogger("apscheduler")   # its warnings would print over the window; the desk reports its own errors
        log.addHandler(logging.NullHandler())
        log.propagate = False
        self._tidy()
        self._scheduler = BackgroundScheduler(timezone=timezone.utc, job_defaults={"coalesce": True, "misfire_grace_time": None, "max_instances": 1})
        self._scheduler.start()
        self._scheduler.add_job(self._step, "interval", seconds=TICK, next_run_time=datetime.now(timezone.utc), id="tick")
        return True

    def stop(self) -> None:
        """Let go of the desk. Runs under way go on; the next desk picks them up."""
        if self._scheduler is not None:
            self._scheduler.shutdown(wait=False)
            self._scheduler = None
        with self._lock:   # a step under way ends first
            if self._held is not None:
                drop_lock(self._held)
                self._held = None

    def _tidy(self) -> None:
        for old in self.store.runs_folder.glob("*.log"):
            try:
                if time.time() - old.stat().st_mtime > KEEP_LOGS:
                    old.unlink()
            except OSError:
                pass

    def _step(self, name: str = "") -> None:
        """APScheduler calls this: every few seconds, and for a job (`name`) at the moment it is due."""
        with self._lock:
            if self._held is not None:
                self._todo |= {name} - {""}
                self.step()

    def step(self) -> None:
        """One look: the jobs file, then the record."""
        try:
            self.reload()
            for name in sorted(self._todo):
                self.release(name)
                self._todo.discard(name)
            self.tick()
        except Exception as exc:  # noqa: BLE001 - one bad step must not stop the desk: say it once, look again next time
            self._problem(f"the job desk had an error: {type(exc).__name__}: {exc}")
        else:
            self._trouble = ""

    _trouble = ""

    def _problem(self, text: str) -> None:
        if text != self._trouble:
            self._trouble = text
            self.notify(text)

    # ---- the jobs file ---------------------------------------------------------------------------------------

    def reload(self) -> None:
        """Take changes of jobs.json. A broken file changes nothing: the last good version goes on."""
        try:
            text = spec.path_of(self.home).read_text(encoding="utf-8-sig")
        except FileNotFoundError:
            text = '{"jobs": {}}'
        if text == self._text:
            return
        first, self._text = self._text is None, text
        try:
            jobs = spec.parse(text)
        except (JobError, TypeError) as exc:
            self.notify(f"jobs.json was not taken, {'no job runs' if first else 'the jobs run as before'}: {exc}")
            return
        self.jobs = jobs
        if self._scheduler is not None:
            for old in self._scheduler.get_jobs():
                if old.id != "tick":
                    old.remove()
            for job in jobs.values():
                if job.scheduled:
                    self._scheduler.add_job(self._step, calendars.JobTrigger(job), args=[job.name], id=f"job:{job.name}")
        now = self.clock()
        for job in jobs.values():
            self._todo.add(job.name)
            if job.scheduled and calendars.next_fire(job, now) is None:
                self.notify(f"{job.name} has no next day: the {job.calendar} calendar ends. Update it: uv lock --upgrade-package exchange-calendars")

    # ---- what is due -----------------------------------------------------------------------------------------

    def release(self, name: str) -> None:
        """Write the days that came due since the schedule was last looked at into the record."""
        job, now = self.jobs.get(name), self.clock()
        if job is None or not job.scheduled:
            return
        with self.store.open() as db:
            seen = db.execute("SELECT upto, rule FROM seen WHERE job = ?", (name,)).fetchone()
            fresh = seen is None or seen["rule"] != job.rule()
            db.execute("INSERT OR REPLACE INTO seen VALUES (?, ?, ?)", (name, stamp(now), job.rule()))
            if fresh:   # a new or changed schedule starts now
                return
            found: deque = deque(maxlen=MOST_MISSED)
            for fire, day in calendars.fires(job, moment(seen["upto"])):
                if fire > now:
                    break
                found.append((fire, day.isoformat()))
            for i, (fire, day) in enumerate(found):
                late = now - fire > ON_TIME
                if job.hold:
                    add_due(db, name, day, fire, "schedule", "held", "the job is on hold", ended=now)
                    event(db, now, name, "held", f"{day}: not run, the job is on hold")
                elif (late and job.catch_up == "none") or (job.catch_up != "all" and i < len(found) - 1):
                    last = i == len(found) - 1
                    due = calendars.deadline(job, fire, calendars.zone(job)) if last else None
                    add_due(db, name, day, fire, "schedule", "missed", "the desk was not running", deadline=due, ended=now)
                    event(db, now, name, "missed", f"{day}: not run, the desk was not running")
                    if last and due is None:   # a job with a deadline alerts through it (_late), not at once
                        self._alert(db, None, name, f"MISSED {name} for {day}: the desk was not running when it was due")
                else:
                    self._add(db, job, day, fire, "catch-up" if late else "schedule", now, calendars.zone(job))
        self._flush()

    def _add(self, db, job: Job, day: str, fire: datetime, how: str, now: datetime, tz) -> None:
        """A day of `job`, and of the jobs that run when it is done."""
        if job.catch_up != "all":
            for old in db.execute("SELECT id, asof FROM due WHERE job = ? AND status = 'waiting' AND how != 'asked'", (job.name,)).fetchall():
                put(db, "due", old["id"], status="skipped", reason=f"{day} came due first", ended=stamp(now))
                event(db, now, job.name, "skipped", f"{old['asof']}: still waiting when {day} came due")
        own = calendars.zone(job) if job.tz else tz
        if add_due(db, job.name, day, fire, how, deadline=calendars.deadline(job, fire, own)) is None:
            return
        event(db, now, job.name, "due", day + (" (catching up)" if how == "catch-up" else ""))
        for follower in self.jobs.values():
            if not follower.scheduled and follower.after[:1] == [job.name]:
                if follower.hold:
                    add_due(db, follower.name, day, fire, how, "held", "the job is on hold", ended=now)
                    event(db, now, follower.name, "held", f"{day}: not run, the job is on hold")
                else:
                    self._add(db, follower, day, fire, how, now, tz)

    # ---- moving the record forward ---------------------------------------------------------------------------

    def tick(self) -> None:
        now, begin = self.clock(), []
        with self.store.open() as db:
            self._ended(db, now)
            self._late(db, now)
            busy = {r["job"] for r in db.execute("SELECT job FROM due WHERE status = 'running'")}
            taken = {word for name in busy if name in self.jobs for word in self.jobs[name].locks}
            for d in map(dict, db.execute("SELECT * FROM due WHERE status = 'waiting' ORDER BY fire, id").fetchall()):
                job = self.jobs.get(d["job"])
                if job is None:
                    put(db, "due", d["id"], status="skipped", reason="the job was removed", ended=stamp(now))
                    continue
                why = self._wait_for(db, job, d, now, busy, taken)
                if why is not None:
                    if why != d["reason"]:
                        put(db, "due", d["id"], reason=why)
                    continue
                busy.add(job.name)
                taken.update(job.locks)
                begin.append(self._begin(db, job, d, now))
        self._flush()
        for run, job in begin:   # after the record is written: a crash here is a lost run, never a second one
            atomic_write(self.store.file(run, "job"), json.dumps(job))
            self.spawn(self.store, run)

    def _wait_for(self, db, job: Job, d: dict, now: datetime, busy: set, taken: set) -> str | None:
        """Why this day cannot start yet; None when it can. A run someone asked for does not wait for other jobs' results."""
        if d["next_try"] and moment(d["next_try"]) > now:
            return d["reason"]
        if d["how"] != "asked":
            if job.hold:
                return "the job is on hold"
            for up in job.after:
                row = db.execute("SELECT status FROM due WHERE job = ? AND asof = ? ORDER BY id DESC LIMIT 1", (up, d["asof"])).fetchone()
                if row is None or row["status"] != "ok":
                    return f"waiting for {up}" + (f" ({row['status']})" if row and row["status"] not in OPEN else "")
        if job.name in busy:
            return "its last run is not over"
        if clash := taken & set(job.locks):
            return f"waiting for the lock {sorted(clash)[0]}"
        return None

    def _begin(self, db, job: Job, d: dict, now: datetime) -> tuple[int, dict]:
        cmd = [fill(x, d["asof"]) for x in job.run]
        attempt = d["attempts"] + 1
        run = db.execute("INSERT INTO runs (due, job, attempt, command, started) VALUES (?, ?, ?, ?, ?)",
                         (d["id"], job.name, attempt, json.dumps(cmd, ensure_ascii=False), stamp(now))).lastrowid
        put(db, "due", d["id"], status="running", attempts=attempt, next_try=None, reason="")
        event(db, now, job.name, "start", f"{d['asof']}: run {run}, try {attempt}: {' '.join(cmd)}")
        return run, {"command": cmd, "cwd": job.cwd, "timeout": job.timeout * 60, "outputs": [fill(x, d["asof"]) for x in job.outputs]}

    def _ended(self, db, now: datetime) -> None:
        """Runs that are over: what they left, or nothing when their process died."""
        for r in map(dict, db.execute("SELECT runs.*, due.asof, due.attempts, due.alerted FROM runs JOIN due ON due.id = runs.due "
                                      "WHERE runs.result = 'running'").fetchall()):
            done = self.store.file(r["id"], "done")
            if not done.is_file():
                if now - moment(r["started"]) < BORN or self.alive(self.store, r["id"]) or done.is_file():
                    continue
                end = {"result": "failed", "detail": "its process ended without a result (the computer restarted, or it was killed)", "ended": stamp(now)}
            else:
                end = json.loads(done.read_text(encoding="utf-8"))
            put(db, "runs", r["id"], result=end["result"], detail=end["detail"], ended=end["ended"])
            self._settle(db, r, end["result"], end["detail"], now)
            for kind in ("job", "done", "lock", "stop"):   # the log stays
                try:
                    self.store.file(r["id"], kind).unlink(missing_ok=True)
                except OSError:   # Windows: the worker is just letting go of it
                    pass

    def _settle(self, db, r: dict, result: str, detail: str, now: datetime) -> None:
        name, day, job = r["job"], r["asof"], self.jobs.get(r["job"])
        event(db, now, name, result, f"{day}: run {r['id']}, try {r['attempt']}" + (f": {detail}" if detail else ""))
        if result == "failed" and job is not None and r["attempts"] <= job.retries:
            again = now + timedelta(minutes=job.retry_wait)
            put(db, "due", r["due"], status="waiting", next_try=stamp(again), reason=f"{detail}; try {r['attempts'] + 1} of {job.retries + 1} follows")
            return
        put(db, "due", r["due"], status=result, reason=detail, ended=stamp(now))
        row = db.execute("SELECT deadline FROM due WHERE id = ?", (r["due"],)).fetchone()
        if result == "failed" and row and row["deadline"] and moment(row["deadline"]) > now:
            return   # it has a deadline: the alert comes then, if the day is still not done (_late)
        if result == "failed":
            tries = f", {r['attempts']} tries" if r["attempts"] > 1 else ""
            held = [j.name for j in self.jobs.values() if name in j.after]
            self._alert(db, r["due"], name, f"FAILED {name} for {day} ({detail}{tries})." + (f" It holds up {', '.join(held)}." if held else "") +
                        f" /jobs log {name}")
        elif result == "ok" and r["alerted"]:
            self._alert(db, r["due"], name, f"DONE {name} for {day}, after the earlier alert")

    def _late(self, db, now: datetime) -> None:
        """A day not done by its deadline: one alert. A day that failed or was missed before it waits for the deadline too,
        so a job with `due_by` alerts only when its day is late (the user's call, 2027-01-01)."""
        for d in map(dict, db.execute("SELECT * FROM due WHERE late = 0 AND deadline < ? AND (status IN ('waiting', 'running') OR "
                                      "(status IN ('failed', 'missed') AND alerted = 0))", (stamp(now),)).fetchall()):
            put(db, "due", d["id"], late=1)
            state = {"running": "still running", "failed": f"failed ({d['reason']})", "missed": "missed: the desk was not running"}.get(
                d["status"], d["reason"] or "not started")
            self._alert(db, d["id"], d["job"], f"LATE {d['job']} for {d['asof']}: not done by its deadline, {state}")

    # ---- alerts ----------------------------------------------------------------------------------------------

    def _alert(self, db, due: int | None, job: str, text: str) -> None:
        event(db, self.clock(), job, "alert", text)
        if due is not None:
            put(db, "due", due, alerted=1)
        self._said.append(text)

    def _flush(self) -> None:
        said, self._said = self._said, []
        for text in said:
            self.notify(text)





def running_somewhere(home: Path) -> bool:
    """Whether some desk runs now."""
    lock = Store(home).folder / "desk.lock"
    if not lock.is_file():
        return False
    fh = hold_lock(lock, lock)
    if fh is None:
        return True
    drop_lock(fh)
    return False


def phone_alert(text: str) -> None:
    """Send an alert to the user's Telegram, when the bot is set up. Sending needs no lock: only reading messages does."""
    token, uid = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(), os.environ.get("SOPHIE_TELEGRAM_USER_ID", "").strip()
    if not token or not uid.isdigit():
        return
    from jobdesk.util import telegram_send

    def send() -> None:
        try:
            telegram_send(token, int(uid), f"Jobs: {text}")
        except Exception:  # noqa: BLE001 - the alert is in the record already
            pass

    threading.Thread(target=send, daemon=True).start()
