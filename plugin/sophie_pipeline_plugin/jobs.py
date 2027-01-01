"""The pipeline's jobs, as SOPHIE sees them: the registry (jobs.toml in the checkout), each job's state, and runs.

Runs always use the pipeline's own interpreter (`<checkout>/.venv`), in a subprocess, with the checkout as the
working directory: SOPHIE's environment never imports pipeline code. A dry run waits for the result; a real
run starts in the background through runner.py (which writes a run record and frees the job's lock), so a
40-minute upload never holds a tool call.

Standard library only (plus sophie_code's clean_env when present), so `python -m sophie_pipeline_plugin.jobs`
works in either environment.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
import tomllib
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

WRITES = ("local", "postgres", "cloud")
NAME_RE = re.compile(r"^[a-z0-9][a-z0-9\-]{0,47}$")
DEFAULT_TIMEOUT = 3600
DRY_TIMEOUT = 600
RUNNER = Path(__file__).resolve().parent / "runner.py"


class JobError(ValueError):
    """A request the registry refuses: no such job, no dry run, a wrong confirmation, a job already running."""


@dataclass
class Job:
    name: str
    about: str
    run: list[str]
    writes: str
    overwrites: str
    dry_run: list[str] | None = None
    status: str | None = None
    log: str | None = None
    desk: str | None = None   # the job on SOPHIE's job desk that runs it on a schedule
    takes: str = ""
    timeout: int = DEFAULT_TIMEOUT
    extra: dict = field(default_factory=dict)


def checkout(explicit: str | Path | None = None) -> Path | None:
    """The pipeline checkout: `explicit`, else SOPHIE_PIPELINE_DIR, else a sophie-pipeline folder next to
    sophie-code's. None when there is none (the plugin then stays off)."""
    cands = [explicit, os.environ.get("SOPHIE_PIPELINE_DIR")]
    try:
        import sophie_code

        cands.append(Path(sophie_code.__file__).resolve().parents[2] / "sophie-pipeline")
    except ImportError:
        pass
    for c in cands:
        if c and (Path(c) / "jobs.toml").is_file():
            return Path(c).resolve()
    return None


def python_of(root: Path) -> Path:
    """The pipeline's own interpreter."""
    win = root / ".venv" / "Scripts" / "python.exe"
    return win if win.is_file() or os.name == "nt" else root / ".venv" / "bin" / "python"


def load(root: Path) -> dict[str, Job]:
    """Every job in `<root>/jobs.toml`, checked: a known `writes`, a run command, an existing script."""
    data = tomllib.loads((root / "jobs.toml").read_text(encoding="utf-8"))
    jobs = {}
    for name, d in (data.get("jobs") or {}).items():
        if not NAME_RE.match(name):
            raise JobError(f"job name {name!r}: lowercase letters, digits and -")
        known = {f for f in Job.__dataclass_fields__ if f not in ("name", "extra")}
        job = Job(name=name, **{k: v for k, v in d.items() if k in known},
                  extra={k: v for k, v in d.items() if k not in known})
        if job.writes not in WRITES:
            raise JobError(f"job {name}: writes is one of {', '.join(WRITES)}")
        if not job.run or not (root / job.run[0]).is_file():
            raise JobError(f"job {name}: its script {job.run[:1]} is not in the checkout")
        jobs[name] = job
    return jobs


def get(root: Path, name: str) -> Job:
    jobs = load(root)
    if name not in jobs:
        raise JobError(f"no job {name!r}; jobs: {', '.join(jobs)}")
    return jobs[name]


# ---- state -------------------------------------------------------------------------------------------------------

def read_status(root: Path, job: Job) -> dict | None:
    """The job's status file (Dataset.status shape: ok, summary, a time), or None."""
    if not job.status:
        return None
    f = root / job.status
    try:
        d = json.loads(f.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"ok": None, "summary": f"no status file yet ({job.status})"}
    return {"ok": d.get("ok"), "summary": d.get("summary") or "",
            "when": d.get("synced_at") or d.get("finished_at") or d.get("when") or ""}


def read_desk() -> dict[str, dict]:
    """The job desk (its own service, sophie-pipeline's jobdesk), one row per desk job, from its local API; {} when it does
    not answer (the tab and the tools work without it)."""
    import urllib.request

    url = (os.environ.get("SOPHIE_DESK_URL") or f"http://127.0.0.1:{os.environ.get('SOPHIE_DESK_PORT') or 8765}").rstrip("/")
    try:
        with urllib.request.urlopen(f"{url}/api/jobs", timeout=5) as r:
            return {row["name"]: row for row in json.load(r).get("jobs", [])}
    except Exception:  # noqa: BLE001
        return {}


def desk_job(name: str | None, desk=read_desk) -> dict | None:
    """What the desk says of the job that runs this one: its last result, the day it was for, next run. Read-only.
    `desk`: the desk's rows, or a function that reads them."""
    if not name:
        return None
    r = (desk() if callable(desk) else desk).get(name)
    if r is None:
        return {"desk": name, "status": "not on the desk"}
    return {"desk": name, "status": r.get("status") or "not run yet", "asof": r.get("asof", ""), "ended": r.get("ended", ""),
            "next": r.get("next", ""), "when": r.get("when", ""), "reason": r.get("reason", "")}


def log_tail(root: Path, job: Job, lines: int = 40) -> str:
    """The last lines of the job's newest log: its scheduled log or SOPHIE's latest run of it."""
    files = [root / job.log] if job.log else []
    runs = sorted((root / "logs" / "sophie-runs").glob(f"{job.name}-*.log")) if (root / "logs" / "sophie-runs").is_dir() else []
    files += runs[-1:]
    files = [f for f in files if f.is_file()]
    if not files:
        return ""
    f = max(files, key=lambda p: p.stat().st_mtime)
    with f.open("rb") as fh:
        fh.seek(max(0, f.stat().st_size - 200_000))
        text = fh.read().decode("utf-8", errors="replace")
    return f"({f.relative_to(root).as_posix()})\n" + "\n".join(text.splitlines()[-max(1, min(lines, 400)):])


def last_run(root: Path, job: Job) -> dict | None:
    """SOPHIE's newest run record of the job (runner.py writes one when a run ends)."""
    recs = sorted((root / "logs" / "sophie-runs").glob(f"{job.name}-*.json")) if (root / "logs" / "sophie-runs").is_dir() else []
    for f in reversed(recs):
        try:
            return json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
    return None


def lock_file(root: Path, job: Job) -> Path:
    return root / "logs" / "sophie-locks" / f"{job.name}.json"


def running(root: Path, job: Job, sched: dict | None = None) -> str | None:
    """Why the job counts as running now (SOPHIE's own run holds the lock, or its desk job is running), or
    None. A lock older than twice the job's timeout is stale and ignored."""
    f = lock_file(root, job)
    if f.is_file() and time.time() - f.stat().st_mtime < 2 * job.timeout:
        try:
            d = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            d = {}
        return f"SOPHIE started it at {d.get('started', '?')} (log {d.get('log', '?')})"
    if sched and sched.get("status") == "running":
        return f"its desk job {sched['desk']} is running now"
    return None


def state(root: Path, job: Job, desk=read_desk) -> dict:
    sched = desk_job(job.desk, desk)
    return {"job": job.name, "about": job.about, "writes": job.writes, "overwrites": job.overwrites,
            "dry_run": bool(job.dry_run), "takes": job.takes, "status": read_status(root, job), "schedule": sched,
            "last_sophie_run": last_run(root, job), "running": running(root, job, sched)}


def schedule_line(sched: dict) -> str:
    """One line on the job's schedule, from the desk."""
    if sched["status"] == "not on the desk":
        return f"desk job {sched['desk']}: not on the desk (jobs.toml names it, SOPHIE's jobs.json does not)"
    text = f"desk job {sched['desk']}: {sched['status']}" + (f" for {sched['asof']}" if sched.get("asof") else "")
    text += f", ended {sched['ended']}" if sched.get("ended") else ""
    text += f" ({sched['reason']})" if sched.get("reason") and sched["status"] != "ok" else ""
    return text + (f"; next {sched['next']}" if sched.get("next") else "")


def format_state(s: dict) -> str:
    st, sched, run = s["status"], s["schedule"], s["last_sophie_run"]
    head = f"**{s['job']}** ({s['writes']}"
    head += ", dry run" if s["dry_run"] else ""
    head += f", ~{s['takes']})" if s["takes"] else ")"
    parts = [head]
    if st:
        flag = "OK" if st["ok"] else ("NEEDS ATTENTION" if st["ok"] is False else "unknown")
        parts.append(f"status {flag}: {st['summary']}".strip())
    if sched:
        parts.append(schedule_line(sched))
    if run:
        parts.append(f"SOPHIE's last run {run.get('ended', '?')}: exit {run.get('exit')}")
    if s["running"]:
        parts.append(f"RUNNING: {s['running']}")
    return "\n  ".join(parts)


# ---- runs --------------------------------------------------------------------------------------------------------

def _env() -> dict:
    try:
        from sophie_code.quant.engines.isolated import clean_env
    except ImportError:  # run on its own: the same cleaning
        env = {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV")}
        env["PYTHONIOENCODING"] = "utf-8"
        return env
    return clean_env()


def dry_run(root: Path, name: str, timeout: int = DRY_TIMEOUT, popen=subprocess.run) -> dict:
    """Run the job's dry run and wait: {"exit", "output" (the last 60 lines)}. Writes nothing by the job's own
    contract (its --dry-run)."""
    job = get(root, name)
    if not job.dry_run:
        raise JobError(f"{name} has no dry run" + ("; a real run needs the user's approval: pipeline_run"
                                                   if job.writes != "cloud" else "; it runs on Cloud Run"))
    py = python_of(root)
    try:
        p = popen([str(py), *job.dry_run], cwd=root, capture_output=True, text=True, encoding="utf-8",
                  errors="replace", timeout=timeout, env=_env())
    except subprocess.TimeoutExpired:
        return {"exit": None, "output": f"dry run stopped after {timeout} s"}
    out = (p.stdout or "") + (("\n" + p.stderr) if p.stderr and p.stderr.strip() else "")
    return {"exit": p.returncode, "output": "\n".join(out.strip().splitlines()[-60:])}


def start(root: Path, name: str, overwrites: str, popen=subprocess.Popen, desk=read_desk) -> dict:
    """Start a real run in the background. `overwrites` must repeat the job's own text, so whoever approves the
    call sees what it replaces. Refused for cloud jobs and while the job runs (SOPHIE's lock or its desk job)."""
    job = get(root, name)
    if job.writes == "cloud":
        raise JobError(f"{name} runs on Cloud Run; it is not run from here (a dry run is: pipeline_dry_run)")
    if " ".join(overwrites.split()) != " ".join(job.overwrites.split()):
        raise JobError(f"overwrites must repeat what {name} replaces, exactly: {job.overwrites!r}")
    why = running(root, job, desk_job(job.desk, desk))
    if why:
        raise JobError(f"{name} is running already: {why}")
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    runs = root / "logs" / "sophie-runs"
    runs.mkdir(parents=True, exist_ok=True)
    log, record = runs / f"{name}-{stamp}.log", runs / f"{name}-{stamp}.json"
    lock = lock_file(root, job)
    lock.parent.mkdir(parents=True, exist_ok=True)
    try:
        with open(lock, "x", encoding="utf-8") as fh:  # x: only one run takes the lock
            json.dump({"started": datetime.now().isoformat(timespec="seconds"), "log": log.relative_to(root).as_posix()}, fh)
    except FileExistsError:
        lock.unlink()  # stale (running() ignored it): take it over
        return start(root, name, overwrites, popen, desk)
    py = python_of(root)
    flags = (subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS) if os.name == "nt" else 0
    popen([str(py), str(RUNNER), str(lock), str(log), str(record), str(job.timeout), "--", str(py), *job.run],
          cwd=root, env=_env(), stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
          creationflags=flags, start_new_session=os.name != "nt")
    return {"job": name, "log": log.relative_to(root).as_posix(), "record": record.relative_to(root).as_posix(),
            "takes": job.takes}


def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="The pipeline's jobs (jobs.toml)")
    ap.add_argument("action", choices=["list", "status", "dry-run"])
    ap.add_argument("job", nargs="?")
    ap.add_argument("--root", default=None)
    a = ap.parse_args(argv)
    root = checkout(a.root) or (Path.cwd() if (Path.cwd() / "jobs.toml").is_file() else None)
    if root is None:
        print("no pipeline checkout (jobs.toml) found; pass --root")
        return 2
    if a.action == "list":
        for j in load(root).values():
            print(f"{j.name:16s} {j.writes:9s} {'dry-run ' if j.dry_run else '        '}{j.about}")
    elif a.action == "status":
        for j in load(root).values():
            if not a.job or j.name == a.job:
                print(format_state(state(root, j)))
    else:
        r = dry_run(root, a.job or "")
        print(r["output"])
        return 0 if r["exit"] == 0 else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
