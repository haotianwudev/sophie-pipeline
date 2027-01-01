"""What people and agents may do with a job. The tools, `/jobs` and `sophie jobs` all come through here. Nothing runs here: a
request is a row or a file that the desk finds at its next look, so it works from any window or shell."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from jobdesk import calendars, spec
from jobdesk.spec import Job, JobError
from jobdesk.store import Store, add_due, event, put, stamp

ACTIONS = ("run", "stop", "hold", "release", "remove")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _get(jobs: dict[str, Job], name: str) -> Job:
    if name not in jobs:
        raise JobError(f"no job {name!r}; jobs: {', '.join(jobs) or 'none yet'}")
    return jobs[name]


def save(home: Path, name: str, values: dict, who: str) -> tuple[Job, bool]:
    """Add a job, or change the given fields of one. Returns it and whether it is new."""
    new = False

    def edit(jobs):
        nonlocal new
        new = name not in jobs
        jobs[name] = spec.make(name, {**(spec.as_dict(jobs[name]) if not new else {}), **values})

    job = spec.change(home, edit)[name]
    with Store(home).open() as db:
        event(db, _now(), name, "added" if new else "changed", ", ".join(f"{k}={v!r}" for k, v in values.items()), who)
    return job, new


def act(home: Path, name: str, action: str, who: str, day: str = "") -> str:
    """Do `action` and say what follows."""
    if action not in ACTIONS:
        raise JobError(f"no action {action!r}; one of {', '.join(ACTIONS)}")
    job = _get(spec.load(home), name)
    store, now = Store(home), _now()
    if action == "run":
        return _ask_run(store, job, who, day, now, spec.load(home))
    if action == "stop":
        return _stop(store, job, who, now)
    if action == "remove":
        def drop(jobs):
            if users := [j.name for j in jobs.values() if name in j.after]:
                raise JobError(f"{', '.join(users)} wait{'s' if len(users) == 1 else ''} for {name}; change that first")
            del jobs[name]

        spec.change(home, drop)
        said = f"{name} is removed from the schedule; its record and logs stay. A run under way goes on to its end."
    else:
        spec.change(home, lambda jobs: setattr(jobs[name], "hold", action == "hold"))
        said = (f"{name} is on hold: its days are recorded but not run, and jobs after it wait. /jobs release {name} lets it go."
                if action == "hold" else f"{name} runs on its schedule again. Days held meanwhile are not made up; /jobs run {name} <day> does one.")
    with store.open() as db:
        event(db, now, name, {"remove": "removed", "hold": "hold", "release": "release"}[action], "", who)
    return said


def _ask_run(store: Store, job: Job, who: str, day: str, now: datetime, jobs: dict[str, Job] | None = None) -> str:
    if day:
        try:
            day = date.fromisoformat(day).isoformat()
        except ValueError:
            raise JobError(f"the day is YYYY-MM-DD, not {day!r}") from None
    elif job.scheduled:
        found = calendars.last_day(job, now)
        day = (found or now.astimezone(calendars.zone(job)).date()).isoformat()
    with store.open() as db:
        if not day:   # it follows another job: the day that one was last due for
            row = db.execute("SELECT asof FROM due WHERE job = ? ORDER BY id DESC LIMIT 1", (job.after[0],)).fetchone() if job.after else None
            day = row["asof"] if row else now.astimezone().date().isoformat()
        if row := db.execute("SELECT id, status FROM due WHERE job = ? AND asof = ? AND status IN ('waiting', 'running')", (job.name, day)).fetchone():
            if row["status"] == "running":
                raise JobError(f"{job.name} is running for {day} already")
            # It was waiting (for another job, or to try again): it is that row that now goes ahead.
            put(db, "due", row["id"], how="asked", next_try=None, reason="")
        else:
            at = now
            while add_due(db, job.name, day, at, "asked") is None:
                at += timedelta(seconds=1)
        event(db, now, job.name, "asked", f"run for {day}", who)
        chain = _queue_followers(db, jobs or {}, job.name, day, now, who)
    then = f" Then, each after the jobs it waits for: {', '.join(chain)}." if chain else ""
    return f"{job.name} starts for {day} within seconds, whatever its schedule, its hold or the jobs before it say.{then}"


def _queue_followers(db, jobs: dict[str, Job], name: str, day: str, now: datetime, who: str, seen: set | None = None) -> list[str]:
    """A run asked for brings the jobs after it for the same day, as a scheduled day does: each waits for the jobs it follows
    (their newest result for that day), so a follower's older result for the day cannot let it start too early."""
    seen = set() if seen is None else seen
    out = []
    for f in jobs.values():
        if name not in f.after or f.scheduled or f.name in seen:
            continue
        seen.add(f.name)
        if f.hold:
            continue
        if not db.execute("SELECT 1 FROM due WHERE job = ? AND asof = ? AND status IN ('waiting', 'running')", (f.name, day)).fetchone():
            at = now
            while add_due(db, f.name, day, at, "chain") is None:
                at += timedelta(seconds=1)
            event(db, now, f.name, "asked", f"run for {day}, after {name}", who)
        out += [f.name, *_queue_followers(db, jobs, f.name, day, now, who, seen)]
    return out


def _stop(store: Store, job: Job, who: str, now: datetime) -> str:
    with store.open() as db:
        rows = db.execute("SELECT id, status, asof FROM due WHERE job = ? AND status IN ('waiting', 'running')", (job.name,)).fetchall()
        if not rows:
            raise JobError(f"{job.name} is neither running nor waiting")
        for r in rows:
            if r["status"] == "running":
                run = db.execute("SELECT max(id) AS id FROM runs WHERE due = ?", (r["id"],)).fetchone()["id"]
                store.file(run, "stop").touch()
            else:
                put(db, "due", r["id"], status="stopped", reason=f"stopped by {who}", ended=stamp(now))
            event(db, now, job.name, "stop", r["asof"], who)
    return f"{job.name} is being stopped. It is not tried again for that day; /jobs run {job.name} starts it anew."
