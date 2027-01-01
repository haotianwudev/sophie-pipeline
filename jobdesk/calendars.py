"""When a job is due. `fires(job, after)` gives (moment in UTC, as-of day) one after another; everything else is built on it.

The as-of day is the day the numbers are for, not the day the job runs: with offset 1 (T+1) Friday's job runs on Monday and
its {date} is Friday. Exchange days, holidays and half days come from `exchange_calendars` (the `jobs` extra)."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
from typing import Iterator
from zoneinfo import ZoneInfo

from apscheduler.triggers.base import BaseTrigger

from jobdesk.spec import AROUND, SESSION_DAYS, WEEKDAYS, Job

UTC = timezone.utc


def local_zone() -> str:
    from tzlocal import get_localzone_name

    return get_localzone_name() or "UTC"


@lru_cache(maxsize=32)
def exchange(code: str):
    try:
        import exchange_calendars
    except ImportError:
        raise ValueError("trading days need the jobs extra: uv sync --extra jobs") from None
    try:
        return exchange_calendars.get_calendar(code)
    except exchange_calendars.errors.InvalidCalendarName:
        raise ValueError(f"no exchange calendar {code!r}; e.g. XNYS (New York), XSHG (Shanghai), XHKG (Hong Kong)") from None


@lru_cache(maxsize=64)
def _days(code: str, on: str) -> tuple[list[date], list[int]]:
    """(the exchange's trading days, the positions of those the rule picks)"""
    days = [d.date() for d in exchange(code).sessions]
    if on == "session":
        return days, list(range(len(days)))
    key = [d.isocalendar()[:2] if on == "week_end" else (d.year, d.month) for d in days]
    if on == "month_start":
        return days, [i for i in range(1, len(days)) if key[i] != key[i - 1]]
    # The last one counts only when the next period has begun: where the calendar stops, the period may not be over.
    return days, [i for i in range(len(days) - 1) if key[i] != key[i + 1]]


def zone(job: Job) -> ZoneInfo:
    if job.tz:
        return ZoneInfo(job.tz)
    return ZoneInfo(str(exchange(job.calendar).tz)) if job.on in SESSION_DAYS else ZoneInfo(local_zone())


def _clock(text: str) -> time:
    return time(int(text[:2]), int(text[3:]))


def _cron(job: Job):
    from apscheduler.triggers.cron import CronTrigger

    parts = job.cron.split()
    if len(parts) != 5:
        raise ValueError("cron has five fields: minute hour day month weekday")
    if any(c.isdigit() for c in parts[4]):  # 1 is Monday in cron and Tuesday in APScheduler
        raise ValueError("cron: write weekdays as names (mon-fri), not numbers")
    return CronTrigger.from_crontab(job.cron, timezone=zone(job))


def check(job: Job) -> None:
    """Raises ValueError when the schedule cannot be used."""
    zone(job)
    if job.cron:
        _cron(job)
    elif job.on in SESSION_DAYS:
        exchange(job.calendar)


def _exchange_fires(job: Job, after: datetime) -> Iterator[tuple[datetime, date]]:
    from bisect import bisect_left

    days, picked = _days(job.calendar, job.on)
    first = bisect_left(days, after.date() - timedelta(days=20 + 2 * job.offset))   # a long holiday week is 10 days
    around = AROUND.fullmatch(job.at)
    cal, tz = exchange(job.calendar), zone(job)
    for i in picked[bisect_left(picked, first):]:
        if i + job.offset >= len(days):
            return
        runs_on = days[i + job.offset]
        if around:
            bell = (cal.session_open if around[1] == "open" else cal.session_close)(runs_on.isoformat())
            moment = bell.to_pydatetime() + timedelta(minutes=int(around[2] or 0))
        else:
            moment = datetime.combine(runs_on, _clock(job.at), tz)
        moment = moment.astimezone(UTC)
        if moment > after:
            yield moment, days[i]


def _plain_fires(job: Job, after: datetime) -> Iterator[tuple[datetime, date]]:
    tz = zone(job)
    wanted = {"daily": WEEKDAYS, "weekdays": WEEKDAYS[:5]}.get(job.on) or job.on.split(",")
    day = after.astimezone(tz).date()
    while True:
        moment = datetime.combine(day, _clock(job.at), tz).astimezone(UTC)
        if WEEKDAYS[day.weekday()] in wanted and moment > after:
            yield moment, day
        day += timedelta(days=1)


def _cron_fires(job: Job, after: datetime) -> Iterator[tuple[datetime, date]]:
    trigger, tz = _cron(job), zone(job)
    while (moment := trigger.get_next_fire_time(None, after + timedelta(microseconds=1))) is not None:
        after = moment.astimezone(UTC)
        yield after, moment.astimezone(tz).date()


def fires(job: Job, after: datetime) -> Iterator[tuple[datetime, date]]:
    after = after.astimezone(UTC)
    if job.cron:
        return _cron_fires(job, after)
    if job.on in SESSION_DAYS:
        return _exchange_fires(job, after)
    return _plain_fires(job, after) if job.on else iter(())


def next_fire(job: Job, after: datetime) -> tuple[datetime, date] | None:
    return next(fires(job, after), None)


def last_day(job: Job, now: datetime) -> date | None:
    """The as-of day of the last time it was due: what "run it now" means."""
    found = None
    for moment, day in fires(job, now - timedelta(days=70)):
        if moment > now:
            break
        found = day
    return found


def deadline(job: Job, due: datetime, tz: ZoneInfo) -> datetime | None:
    if not job.due_by:
        return None
    if job.due_by[0] == "+":
        return due + timedelta(minutes=int(job.due_by))
    moment = datetime.combine(due.astimezone(tz).date(), _clock(job.due_by), tz)
    if moment <= due:
        moment = datetime.combine(moment.date() + timedelta(days=1), _clock(job.due_by), tz)
    return moment.astimezone(UTC)


class JobTrigger(BaseTrigger):
    """APScheduler's view of a job's schedule."""

    def __init__(self, job: Job) -> None:
        self.job = job

    def get_next_fire_time(self, previous_fire_time, now):
        after = max(previous_fire_time, now - timedelta(microseconds=1)) if previous_fire_time else now - timedelta(microseconds=1)
        found = next_fire(self.job, after)
        return found[0] if found else None
