"""The board (one row per job), a job's card and its log: the same everywhere, from the record."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from itertools import islice, takewhile
from pathlib import Path
from statistics import median

from jobdesk import calendars, spec
from jobdesk.desk import running_somewhere
from jobdesk.store import OPEN, Store, command, moment

TROUBLE = ("failed", "missed")
HISTORY = 20
RECORD = 30   # the newest runs a job's record and usual time are taken from
SIGNS = {"ok": "✓", "failed": "✗", "missed": "✗", "running": "▶", "waiting": "…", "stopped": "■", "held": "‖", "skipped": "–", "": "·"}


def clock(text: str | None) -> str:
    """A stored UTC time on this computer's clock."""
    return moment(text).astimezone().strftime("%Y-%m-%d %H:%M") if text else ""


def near(when: datetime, now: datetime) -> str:
    """A time as a person says it: today 16:30, tomorrow 09:00, Mon 4 Jan 16:30."""
    when, now = when.astimezone(), now.astimezone()
    days = (when.date() - now.date()).days
    day = {0: "today", 1: "tomorrow", -1: "yesterday"}.get(days) or f"{when:%a} {when.day} {when:%b}" + (f" {when.year}" if when.year != now.year and abs(days) > 180 else "")
    return f"{day} {when:%H:%M}"


def span(seconds: float) -> str:
    s = int(seconds)
    return f"{s} s" if s < 120 else f"{s // 60} min" if s < 7200 else f"{s // 3600} h {s % 3600 // 60} min"


def seconds_of(run: dict | None) -> float | None:
    return (moment(run["ended"]) - moment(run["started"])).total_seconds() if run and run["ended"] else None


def took(run: dict | None) -> str:
    s = seconds_of(run)
    return "" if s is None else span(s)


def in_trouble(r: dict) -> bool:
    return r["status"] in TROUBLE or (r["late"] and r["status"] in OPEN)


def in_order(jobs: dict[str, spec.Job], rows: dict[str, dict]) -> list[dict]:
    """Each job, then the jobs that follow it, one step deeper (`depth`); chains in trouble come first."""
    below: dict[str, list[str]] = {}
    for job in jobs.values():
        below.setdefault(job.after[0] if job.after and not job.scheduled else "", []).append(job.name)

    def chain(name: str, depth: int) -> list[dict]:
        return [{**rows[name], "depth": depth}] + [r for n in sorted(below.get(name, [])) for r in chain(n, depth + 1)]

    chains = [chain(name, 0) for name in sorted(below.get("", []))]
    return [r for c in sorted(chains, key=lambda c: not any(map(in_trouble, c))) for r in c]


def board(home: Path, now: datetime | None = None) -> dict:
    """{"jobs": [row], "desk": bool, "error": why jobs.json cannot be read}"""
    now, store = now or datetime.now(timezone.utc), Store(home)
    try:
        jobs, error = spec.load(home), ""
    except (spec.JobError, TypeError, OSError) as exc:
        jobs, error = {}, str(exc)
    last = {d["job"]: d for d in store.read("SELECT * FROM due WHERE id IN (SELECT max(id) FROM due GROUP BY job)")}
    runs = {r["due"]: r for r in store.read("SELECT * FROM runs WHERE id IN (SELECT max(id) FROM runs GROUP BY due)")}
    past = records(store)
    rows = {}
    for job in jobs.values():
        d = last.get(job.name)
        run = runs.get(d["id"]) if d else None
        following = calendars.next_fire(job, now) if job.scheduled and not job.hold else None
        rows[job.name] = {
            "name": job.name, "about": job.about, "when": job.when(), "hold": job.hold, "after": job.after, "due_by": job.due_by,
            "status": d["status"] if d else "", "asof": d["asof"] if d else "", "reason": d["reason"] if d else "", "late": bool(d and d["late"]),
            "ended": clock(d["ended"]) if d else "", "took": took(run), "tries": d["attempts"] if d else 0,
            "for": span((now - moment(run["started"])).total_seconds()) if run and d["status"] == "running" else "",
            "next": following[0].astimezone().strftime("%Y-%m-%d %H:%M") if following else "", "next_near": near(following[0], now) if following else "",
            "next_day": following[1].isoformat() if following else "", "command": " ".join(job.run), "cwd": job.cwd, **past.get(job.name, NO_RECORD)}
    return {"jobs": in_order(jobs, rows), "desk": running_somewhere(home), "error": error}


NO_RECORD = {"done": 0, "of": 0, "usual": ""}


def records(store: Store) -> dict[str, dict]:
    """Of each job's newest days that were to run: how many were done (`done` of `of`), and how long a good run usually takes."""
    found: dict[str, dict] = {}
    for d in store.read("SELECT due.job, due.status, runs.started, runs.ended FROM due LEFT JOIN runs ON runs.id = (SELECT max(id) FROM runs WHERE due = due.id) "
                        "WHERE due.status IN ('ok', 'failed', 'missed') ORDER BY due.id DESC"):
        r = found.setdefault(d["job"], {"done": 0, "of": 0, "times": []})
        if r["of"] < RECORD:
            r["of"] += 1
            r["done"] += d["status"] == "ok"
            if d["status"] == "ok" and d["ended"]:
                r["times"].append(seconds_of(d))
    return {name: {"done": r["done"], "of": r["of"], "usual": span(median(r["times"])) if r["times"] else ""} for name, r in found.items()}


def grid(home: Path, days: int = 14, ahead: int = 7, now: datetime | None = None) -> dict:
    """{"days": the newest as-of days, oldest first, then the days the schedule has next; "planned": those coming days;
    "cells": {job: {day: {"status", "late", "tries", "run"}}}}: every job's result for every day (`run`: its newest attempt,
    whose log the dashboard opens), and "planned" with the time where the schedule has it due and it has not come yet."""
    store = Store(home)
    shown = [r["asof"] for r in store.read("SELECT DISTINCT asof FROM due ORDER BY asof DESC LIMIT ?", (days,))][::-1]
    cells: dict[str, dict] = {}
    rows = store.read("SELECT due.job, due.asof, due.status, due.late, due.attempts, (SELECT max(id) FROM runs WHERE runs.due = due.id) AS run "
                      "FROM due WHERE asof >= ? ORDER BY due.id", (shown[0],)) if shown else []
    for d in rows:
        cells.setdefault(d["job"], {})[d["asof"]] = {"status": d["status"], "late": bool(d["late"]), "tries": d["attempts"], "run": d["run"]}   # the newest row wins
    planned = []
    for u in upcoming(home, now, ahead, limit=200):
        for name in (u["name"], *u["then"]):
            if u["day"] not in cells.get(name, {}):
                cells.setdefault(name, {})[u["day"]] = {"status": "planned", "at": u["at"], "after": name != u["name"]}
        if u["day"] not in shown and u["day"] not in planned:
            planned.append(u["day"])
    return {"days": shown + sorted(planned), "planned": sorted(planned), "cells": cells}


def day(home: Path, asof: str, now: datetime | None = None) -> dict:
    """Every job on one as-of day: what happened (its newest row that day, and its newest attempt), or whether its schedule
    has it due that day at all (followers as the job they follow). {"day", "jobs": [{"name", "depth", "status", "tries", "run",
    "reason", "due", "late"}]}"""
    from datetime import date as _date

    now = now or datetime.now(timezone.utc)
    want = _date.fromisoformat(asof)
    b = board(home, now)
    jobs = {j.name: j for j in spec.load(home).values()} if not b["error"] else {}
    store = Store(home)
    rows = {d["job"]: d for d in store.read("SELECT due.*, (SELECT max(id) FROM runs WHERE runs.due = due.id) AS run FROM due WHERE asof = ? ORDER BY id", (asof,))}
    when: dict[str, str] = {}

    def due_on(job) -> str:
        if job.name in when:
            return when[job.name]
        said = "not a day for it"
        if job.scheduled:
            start = datetime.combine(want - timedelta(days=10), datetime.min.time(), timezone.utc)
            for moment, d in islice(calendars.fires(job, start), 400):
                if d == want:
                    said = f"due {moment.astimezone():%Y-%m-%d %H:%M}"
                    break
                if d > want:
                    break
        elif job.after and job.after[0] in jobs:
            up = due_on(jobs[job.after[0]])
            said = f"after {job.after[0]}" if up.startswith("due") else up
        else:
            said = "only when asked"
        when[job.name] = said
        return said

    out = []
    for r in b["jobs"]:
        d = rows.get(r["name"])
        job = jobs.get(r["name"])
        base = {"name": r["name"], "depth": r["depth"], "about": r["about"]}
        if d:
            out.append({**base, "status": d["status"], "tries": d["attempts"], "run": d["run"], "reason": d["reason"], "late": bool(d["late"]),
                        "due": clock(d["fire"]), "ended": clock(d["ended"]), "how": d["how"]})
        else:
            said = due_on(job) if job else ""
            out.append({**base, "status": "planned" if want >= now.date() and said.startswith(("due", "after")) else "none",
                        "tries": 0, "run": None, "reason": said, "late": False, "due": "", "ended": "", "how": ""})
    return {"day": asof, "jobs": out}


def upcoming(home: Path, now: datetime | None = None, days: int = 7, limit: int = 12) -> list[dict]:
    """What comes due in the next days, with the jobs that follow each: [{"at", "name", "day", "then"}]"""
    now = now or datetime.now(timezone.utc)
    try:
        jobs = spec.load(home)
    except (spec.JobError, TypeError, OSError):
        return []

    def then(name: str) -> list[str]:
        return [x for j in jobs.values() if not j.scheduled and not j.hold and j.after[:1] == [name] for x in (j.name, *then(j.name))]

    found = []
    for job in jobs.values():
        if job.scheduled and not job.hold:
            for when, day in islice(takewhile(lambda f: f[0] <= now + timedelta(days=days), calendars.fires(job, now)), limit):
                found.append((when, job.name, day))
    return [{"at": near(when, now), "name": name, "day": day.isoformat(), "then": then(name)} for when, name, day in sorted(found)[:limit]]


def trouble(home: Path) -> dict:
    """{"failed", "late", "running"}: how many jobs, from the record alone (cheap: the status bar asks every few seconds)."""
    try:
        names = set(json.loads(spec.path_of(home).read_text(encoding="utf-8-sig"))["jobs"])
    except (OSError, ValueError, KeyError, TypeError):
        return {"failed": 0, "late": 0, "running": 0}
    rows = [r for r in Store(home).read("SELECT job, status, late FROM due WHERE id IN (SELECT max(id) FROM due GROUP BY job)") if r["job"] in names]
    return {"failed": sum(r["status"] in TROUBLE for r in rows), "late": sum(bool(r["late"]) and r["status"] in OPEN for r in rows),
            "running": sum(r["status"] == "running" for r in rows)}


def state(r: dict) -> str:
    """How its last day stands, in a few words."""
    text = r["status"] or "not run yet"
    if r["for"]:
        text += f" {r['for']}" + (f" (usually {r['usual']})" if r["usual"] else "")
    if r["late"]:
        text += ", LATE" if r["status"] != "ok" else ", was late"
    return text + (", on hold" if r["hold"] and r["status"] != "held" else "")


def lines(rows: list[dict]) -> list[str]:
    """The board as text, in columns: sign and name (followers below the job they wait for), state, day, next run, why."""
    cells = [(f"{SIGNS[r['status']]} {'  ' * (r['depth'] - 1) + '└ ' if r['depth'] else ''}{r['name']}", state(r), f"for {r['asof']}" if r["asof"] else "",
              f"next {r['next_near']}" if r["next"] else r["when"], r["reason"]) for r in rows]
    wide = [max((len(c[i]) for c in cells), default=0) for i in range(4)]
    return ["  ".join([*(c[i].ljust(wide[i]) for i in range(4)), c[4]]).rstrip() for c in cells]


def headline(rows: list[dict]) -> str:
    bad, count = [r["name"] for r in rows if in_trouble(r)], lambda s: sum(r["status"] == s for r in rows)
    parts = [f"{len(bad)} need{'s' if len(bad) == 1 else ''} you: {', '.join(bad)}" if bad else "no trouble",
             *(f"{count(s)} {word}" for s, word in (("ok", "done"), ("running", "running"), ("waiting", "waiting")) if count(s))]
    return " · ".join(parts)


def desk_line(b: dict) -> str:
    if b["error"]:
        return f"jobs.json cannot be used: {b['error']}"
    return "" if b["desk"] else ("Nothing starts now: the job desk is not running (the Windows task \"SOPHIE job desk\" starts it at logon; "
                                 "by hand: `python -m jobdesk serve` in sophie-pipeline).")


def board_text(home: Path) -> str:
    b = board(home)
    shown = [headline(b["jobs"]), *lines(b["jobs"])] if b["jobs"] else [] if b["error"] else ["No jobs yet. Ask SOPHIE to schedule one, in plain words."]
    return "\n".join([x for x in (desk_line(b),) if x] + shown)


def history(home: Path, name: str, limit: int = HISTORY) -> list[dict]:
    store = Store(home)
    rows = store.read("SELECT * FROM due WHERE job = ? ORDER BY id DESC LIMIT ?", (name, limit))
    runs = {r["due"]: r for r in store.read("SELECT * FROM runs WHERE id IN (SELECT max(id) FROM runs WHERE job = ? GROUP BY due)", (name,))}
    return [{"asof": d["asof"], "due": clock(d["fire"]), "how": d["how"], "status": d["status"], "late": bool(d["late"]), "tries": d["attempts"],
             "ended": clock(d["ended"]), "took": took(runs.get(d["id"])), "seconds": seconds_of(runs.get(d["id"])), "reason": d["reason"],
             "run": (runs.get(d["id"]) or {}).get("id")} for d in rows]


def events(home: Path, name: str = "", limit: int = 50) -> list[dict]:
    where, args = ("WHERE job = ? ", (name, limit)) if name else ("", (limit,))
    return [{**e, "at": clock(e["at"])} for e in Store(home).read(f"SELECT at, job, kind, who, text FROM events {where}ORDER BY id DESC LIMIT ?", args)]


def log(home: Path, name: str, count: int = 40) -> str:
    """The end of the log of the job's newest attempt."""
    store = Store(home)
    run = next(iter(store.read("SELECT * FROM runs WHERE job = ? ORDER BY id DESC LIMIT 1", (name,))), None)
    if run is None:
        return f"{name} has not run yet."
    path = store.file(run["id"], "log")
    try:
        with path.open("rb") as fh:
            fh.seek(max(0, path.stat().st_size - 200_000))
            text = fh.read().decode("utf-8", errors="replace")
    except OSError:
        text = "(no log)"
    return f"run {run['id']} ({run['result']}), {command(run)}\n{path}\n" + "\n".join(text.splitlines()[-max(1, min(count, 400)):])


def card(home: Path, name: str) -> str:
    """One job as Markdown."""
    b = board(home)
    r = next((x for x in b["jobs"] if x["name"] == name), None)
    if r is None:
        return desk_line(b) if b["error"] else f"No job {name}."
    out = [f"**{name}**" + (f": {r['about']}" if r["about"] else ""), "", f"- Now: {SIGNS[r['status']]} {state(r)}" + (f" for {r['asof']}" if r["asof"] else "") + (f": {r['reason']}" if r["reason"] else ""),
           f"- Schedule: {r['when']}" + (f"; next {r['next_near']}, for {r['next_day']}" if r["next"] else "")]
    out += [f"- Record: {r['done']} of the last {r['of']} days done" + (f", usually in {r['usual']}" if r["usual"] else "")] if r["of"] else []
    out += [f"- Deadline: {r['due_by']}"] if r["due_by"] else []
    out += [f"- Runs: `{r['command']}` in `{r['cwd']}`", "", "| For | Due | How | Result | Tries | Ended | Took | Note |", "|---|---|---|---|---|---|---|---|"]
    out += ["| " + " | ".join(str(x).replace("|", "\\|") for x in (h["asof"], h["due"], h["how"], h["status"] + (", late" if h["late"] else ""), h["tries"],
                                                               h["ended"], h["took"], h["reason"])) + " |" for h in history(home, name, 10)]
    return "\n".join(out + ["", f"`/jobs log {name}` shows its last output."])
