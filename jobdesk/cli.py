"""The job desk from a shell, for the user and for other agents (run from the sophie-pipeline folder, its .venv python):

    python -m jobdesk                        the board: how every job stands and when it runs next
    python -m jobdesk show NAME              its schedule and last runs
    python -m jobdesk log NAME               the end of its newest log
    python -m jobdesk events [NAME]          who did what and when, newest first
    python -m jobdesk save NAME '{"run": ["python", "run.py"], "cwd": "...", "on": "session", "at": "close+30"}'
    python -m jobdesk run NAME [YYYY-MM-DD]  also: stop, hold, release, remove
    python -m jobdesk serve                  the desk itself and its local API (the logon task runs this; restarts on new code)
    python -m jobdesk start                  the desk alone, in this terminal, until Ctrl+C

Exit code: 0 done, 1 refused. The board gives 1 when a job's last run failed, was missed or is late.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from jobdesk import control, report
from jobdesk.spec import JobError


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m jobdesk", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("do", nargs="?", default="board", choices=["board", "show", "log", "events", "save", "start", "serve", *control.ACTIONS])
    p.add_argument("name", nargs="?", default="")
    p.add_argument("value", nargs="?", default="", help="run: the day; save: the fields as JSON, or - for stdin")
    p.add_argument("--from", dest="who", default="command line", metavar="NAME", help="who asks, for the record")
    p.add_argument("--lines", type=int, default=40)
    return p


def run(argv, home: Path) -> tuple[int, str]:
    a = parser().parse_args(argv)
    if a.do == "start":
        return start(home)
    if a.do == "serve":
        from jobdesk import server

        return server.serve(home)
    if a.do == "board":
        b = report.board(home)
        bad = b["error"] or any(map(report.in_trouble, b["jobs"]))
        return int(bool(bad)), report.board_text(home)
    if a.do == "events":
        return 0, "\n".join(f"{e['at']}  {e['job']}  {e['kind']}  {e['text']}  ({e['who']})" for e in report.events(home, a.name, a.lines)) or "nothing recorded yet"
    if not a.name:
        return 1, f"Error: python -m jobdesk {a.do} NAME"
    try:
        if a.do == "show":
            return 0, report.card(home, a.name)
        if a.do == "log":
            return 0, report.log(home, a.name, a.lines)
        if a.do == "save":
            values = json.loads(sys.stdin.read() if a.value == "-" else a.value or "{}")
            job, new = control.save(home, a.name, values, a.who)
            return 0, f"{a.name} is {'scheduled' if new else 'changed'}: {job.when()}."
        return 0, control.act(home, a.name, a.do, a.who, a.value)
    except (JobError, TypeError, ValueError, OSError) as exc:
        return 1, f"Error: {exc}"


def start(home: Path) -> tuple[int, str]:
    from jobdesk.desk import Desk, phone_alert

    def say(text: str) -> None:
        print(text, flush=True)
        phone_alert(text)

    desk = Desk(home, notify=say)
    if not desk.start():
        return 1, "Another desk runs already."
    print("The desk runs here; Ctrl+C ends it. Jobs under way go on.", flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        return 0, "The desk is closed."
    finally:
        desk.stop()


def main(argv) -> int:
    from jobdesk.util import home, load_env

    load_env()
    code, out = run(argv, home())
    print(out)
    return code
