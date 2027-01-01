"""What a job is, and the file that holds them (`SOPHIE_HOME/jobs/jobs.json`: {"jobs": {name: {field: value}}}).

The file may be edited by hand; `load` checks it, and the desk keeps the last good version when it is broken."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path
from zoneinfo import ZoneInfo

from jobdesk.util import atomic_write, file_lock

NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,47}")
CLOCK = re.compile(r"([01]\d|2[0-3]):[0-5]\d")
AROUND = re.compile(r"(open|close)([+-]\d{1,3})?")          # minutes around the exchange's real open or close
WEEKDAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
SESSION_DAYS = ("session", "week_end", "month_start", "month_end")
PLAIN_DAYS = ("daily", "weekdays")
CATCH_UP = ("latest", "all", "none")


class JobError(ValueError):
    """A job or a request that cannot be used; the message says what to change."""


@dataclass
class Job:
    name: str
    about: str = ""                 # what it does, in one line
    run: list[str] = field(default_factory=list)   # the program and its arguments; {date} and {yyyymmdd} become the as-of day
    cwd: str = ""                   # the folder it runs in
    on: str = ""                    # session | week_end | month_start | month_end (the calendar's days), daily | weekdays | "mon,thu"
    at: str = ""                    # "17:30", or "close+30" / "open-15": minutes around the real close or open, right on half days
    calendar: str = "XNYS"          # the exchange: XNYS, XSHG, XHKG, XLON, ...
    offset: int = 0                 # trading days after the as-of day: 1 = T+1
    tz: str = ""                    # empty: the exchange's for its days, else this computer's
    cron: str = ""                  # five fields, instead of on / at
    after: list[str] = field(default_factory=list)   # waits until these are done for the same as-of day; alone: runs when they are
    due_by: str = ""                # the deadline: "19:00", or "+90" minutes after it was due; an alert when it is not done by then
    retries: int = 0
    retry_wait: int = 5             # minutes
    timeout: int = 60               # minutes
    locks: list[str] = field(default_factory=list)   # jobs that share a word here never run at the same time
    outputs: list[str] = field(default_factory=list)   # files the run must have written, or it counts as failed
    catch_up: str = "latest"        # days missed while SOPHIE was closed: latest | all | none
    hold: bool = False

    @property
    def scheduled(self) -> bool:
        return bool(self.on or self.cron)

    def rule(self) -> str:
        """The parts that say when: a change here starts the schedule afresh, it never runs old days."""
        return json.dumps([self.on, self.at, self.calendar, self.offset, self.tz, self.cron])

    def when(self) -> str:
        """The schedule in words."""
        if self.cron:
            text = f"cron {self.cron}"
        elif self.on in SESSION_DAYS:
            day = {"session": "every trading day", "week_end": "last trading day of the week", "month_start": "first trading day of the month",
                   "month_end": "last trading day of the month"}[self.on]
            text = f"{day} ({self.calendar})" + (f", {self.offset} trading day{'s' if self.offset > 1 else ''} later" if self.offset else "") + f", {self.at}"
        elif self.on:
            text = f"{self.on} {self.at}"
        else:
            return "after " + ", ".join(self.after) if self.after else "only when asked"
        return text + (f" {self.tz}" if self.tz else "") + (", after " + ", ".join(self.after) if self.after else "")


def folder(home: Path) -> Path:
    return Path(home) / "jobs"


def path_of(home: Path) -> Path:
    return folder(home) / "jobs.json"


def _check_one(job: Job) -> None:
    def bad(why: str):
        raise JobError(f"job {job.name}: {why}")

    if not NAME.fullmatch(job.name):
        raise JobError(f"job name {job.name!r}: lowercase letters, digits and -, at most 48")
    for f in ("run", "after", "locks", "outputs"):
        v = getattr(job, f)
        if not isinstance(v, list) or not all(isinstance(x, str) and x.strip() for x in v):
            bad(f"{f} is a list of texts")
    for f in ("offset", "retries", "retry_wait", "timeout"):
        if type(getattr(job, f)) is not int or getattr(job, f) < 0:
            bad(f"{f} is a whole number, 0 or more")
    for f in ("about", "cwd", "on", "at", "calendar", "tz", "cron", "due_by", "catch_up"):
        if not isinstance(getattr(job, f), str):
            bad(f"{f} is a text")
    if type(job.hold) is not bool:
        bad("hold is true or false")
    if not job.run:
        bad('run is missing: the program and its arguments, e.g. ["python", "run.py"]')
    if not job.cwd or not Path(job.cwd).is_absolute():
        bad("cwd is the full path of the folder it runs in")
    if job.timeout < 1:
        bad("timeout is at least 1 minute")
    if job.offset > 20 or job.retries > 20:
        bad("offset and retries are at most 20")
    if job.catch_up not in CATCH_UP:
        bad(f"catch_up is one of {', '.join(CATCH_UP)}")
    if job.due_by and not (CLOCK.fullmatch(job.due_by) or re.fullmatch(r"\+\d{1,4}", job.due_by)):
        bad('due_by is a time like "19:00" or minutes like "+90"')
    if job.tz:
        try:
            ZoneInfo(job.tz)
        except Exception:  # noqa: BLE001 - zoneinfo raises several kinds for a bad key
            bad(f"no time zone {job.tz!r}; use a name like America/New_York")
    if job.cron and (job.on or job.at):
        bad("use either cron or on + at")
    if job.on and not job.at:
        bad('at is missing: "17:30", or "close+30"')
    if job.at and not job.on:
        bad("on is missing: which days")
    if job.on:
        on_exchange = job.on in SESSION_DAYS
        if not on_exchange and job.on not in PLAIN_DAYS and not all(d in WEEKDAYS for d in job.on.split(",")):
            bad(f"on is one of {', '.join(SESSION_DAYS + PLAIN_DAYS)}, or days like mon,thu")
        if not CLOCK.fullmatch(job.at) and not (on_exchange and AROUND.fullmatch(job.at)):
            bad('at is a time like "17:30"' + (', or "close+30" / "open-15"' if on_exchange else "; open and close need a trading-day rule"))
        if job.offset and not on_exchange:
            bad("offset counts trading days: it needs on = " + " | ".join(SESSION_DAYS))
    if job.scheduled:
        from jobdesk import calendars

        try:
            calendars.check(job)
        except ValueError as exc:
            bad(str(exc))


def check(jobs: dict[str, Job]) -> None:
    """Every job on its own, then how they hang together."""
    for job in jobs.values():
        _check_one(job)
    for job in jobs.values():
        for up in job.after:
            if up not in jobs:
                raise JobError(f"job {job.name}: after names {up!r}, which is not a job")
            if not jobs[up].scheduled and not jobs[up].after:
                raise JobError(f"job {job.name}: {up} has no schedule, so nothing would start {job.name} after it")
    done: set[str] = set()

    def walk(name: str, trail: tuple[str, ...]) -> None:
        if name in trail:
            raise JobError("jobs wait for each other in a circle: " + " → ".join((*trail[trail.index(name):], name)))
        if name not in done:
            for up in jobs[name].after:
                walk(up, (*trail, name))
            done.add(name)

    for name in jobs:
        walk(name, ())


def make(name: str, values: dict) -> Job:
    known = {f.name for f in fields(Job)} - {"name"}
    if not isinstance(values, dict):
        raise JobError(f"job {name}: its entry is a set of fields")
    if extra := sorted(set(values) - known):
        raise JobError(f"job {name}: no such field {', '.join(extra)}; fields: {', '.join(sorted(known))}")
    return Job(name=name, **values)


def parse(text: str) -> dict[str, Job]:
    try:
        data = json.loads(text)
    except ValueError as exc:
        raise JobError(f"jobs.json is not valid JSON: {exc}") from None
    entries = data.get("jobs") if isinstance(data, dict) else None
    if not isinstance(entries, dict):
        raise JobError('jobs.json needs {"jobs": {"name": {...}}}')
    jobs = {name: make(name, values) for name, values in entries.items()}
    check(jobs)
    return jobs


def load(home: Path) -> dict[str, Job]:
    """The jobs, checked; none when there is no file. Raises JobError."""
    try:
        text = path_of(home).read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return {}
    return parse(text)


def as_dict(job: Job) -> dict:
    """What differs from the defaults: the file stays short enough to read."""
    blank = asdict(Job(name=job.name))
    return {k: v for k, v in asdict(job).items() if k != "name" and v != blank[k]}


def change(home: Path, edit) -> dict[str, Job]:
    """Read, `edit(jobs)` in place, check and write, against every other SOPHIE."""
    with file_lock(path_of(home)):
        jobs = load(home)
        edit(jobs)
        check(jobs)
        atomic_write(path_of(home), json.dumps({"jobs": {n: as_dict(j) for n, j in jobs.items()}}, indent=2, ensure_ascii=False) + "\n")
    return jobs
