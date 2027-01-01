"""The desk as a service: `python -m jobdesk serve`, started at logon (Windows task "SOPHIE job desk").

- Runs the desk (desk.py): takes it when no other desk has it, and waits to take over while one does.
- A local JSON API on 127.0.0.1 (SOPHIE_DESK_PORT, default 8765) for the dashboard and for SOPHIE:
      GET  /api/health                      {"desk": this process runs the desk, "pid", "code"}
      GET  /api/jobs                        the board, the day grid, what comes up, the newest events
      GET  /api/jobs/one?name=N             a job's runs, events and newest log
      GET  /api/jobs/run?id=R               one run: its command, times, result and log (the cache folder's jobs/runs/R.log)
      GET  /api/jobs/trouble                failed, late and running jobs (cheap: for a status bar)
      GET  /api/jobs/day?day=YYYY-MM-DD     every job on that as-of day: what happened, or whether its schedule has it due
      GET  /api/jobs/text?what=board|card|log|events[&name=N&lines=L]   the same as text, for SOPHIE's tools and /jobs
      GET  /api/jobs/alerts?after=ID        alerts recorded after event ID, and the newest event's id
      POST /api/jobs/action {"name", "action", "day", "who"}   run (with the chain after it), stop, hold, release, remove
      POST /api/jobs/save {"name", "values", "clear", "who"}    add a job or change some of its fields
  Loopback only, a Host check against DNS rebinding, and POST only as JSON from this origin (or no browser at all).
- Restarts itself when its code changes (this folder's .py files): the desk's record survives a restart and runs under way
  are their own processes, so nothing is lost or run twice. Its own output goes to the cache folder's jobs/desk.log.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from jobdesk import control, report
from jobdesk.spec import JobError
from jobdesk.store import Store

PORT = int(os.environ.get("SOPHIE_DESK_PORT") or 8765)
CODE = Path(__file__).resolve().parent
LOOK = 5        # seconds between looks at the code and at the desk's lock
ACTIONS = ("run", "stop", "hold", "release", "remove")


def code_stamp() -> dict[str, float]:
    return {p.name: p.stat().st_mtime for p in CODE.glob("*.py")}


def run_detail(home: Path, run: int, lines: int = 400) -> dict:
    store = Store(home)
    rows = store.read("SELECT runs.*, due.asof FROM runs JOIN due ON due.id = runs.due WHERE runs.id = ?", (run,))
    if not rows:
        raise KeyError(run)
    r = dict(rows[0])
    f = store.file(run, "log")
    text = f.read_text(encoding="utf-8", errors="replace") if f.is_file() else "(no log: older than the kept logs, or not written yet)"
    return {**r, "command": " ".join(json.loads(r["command"])), "log": "\n".join(text.splitlines()[-lines:]), "log_file": str(f)}


def text(home: Path, what: str, name: str = "", lines: int = 40) -> dict:
    """The board, a job's card, its log or the events as text (report.py's own words), and the board's parts for a list."""
    if what == "card":
        return {"text": report.card(home, name)}
    if what == "log":
        return {"text": report.log(home, name, lines)}
    if what == "events":
        found = report.events(home, name, lines)
        return {"text": "\n".join(f"{e['at']}  {e['job']}  {e['kind']}  {e['text']}  ({e['who']})" for e in found) or "nothing recorded yet"}
    b = report.board(home)
    return {"text": report.board_text(home), "desk_line": report.desk_line(b), "error": b["error"], "headline": report.headline(b["jobs"]),
            "lines": report.lines(b["jobs"]), "names": [r["name"] for r in b["jobs"]], "desk": b["desk"]}


def save(home: Path, name: str, values: dict, clear: list, who: str) -> dict:
    """Add or change a job; clear: fields back to their default. What it says names the next run."""
    from jobdesk import spec

    blank = spec.Job(name=name)
    for f in clear:
        if not hasattr(blank, f) or f in ("name", "hold"):
            raise JobError(f"clear: no field {f!r}")
        values[f] = getattr(blank, f)
    job, new = control.save(home, name, values, who)
    b = report.board(home)
    row = next((r for r in b["jobs"] if r["name"] == name), {})
    said = f"{name} is {'scheduled' if new else 'changed'}: {job.when()}." + (f" Next: {row['next']}, for {row['next_day']}." if row.get("next") else "")
    return {"said": said, "new": new, "desk_line": report.desk_line(b)}


def api(home: Path, method: str, route: str, qs: dict, body: dict | None, state: dict) -> tuple[int, object]:
    """One request, as (status, JSON). Shared by the HTTP handler and the tests."""
    one = lambda k: (qs.get(k) or [""])[0]   # noqa: E731
    if method == "GET":
        if route == "/api/health":
            return 200, {"desk": state.get("desk", False), "pid": os.getpid(), "code": state.get("code", ""), "since": state.get("since", "")}
        if route == "/api/jobs":
            return 200, {**report.board(home), **report.grid(home), "upcoming": report.upcoming(home), "events": report.events(home, limit=60)}
        if route == "/api/jobs/one" and one("name"):
            name = one("name")
            return 200, {"history": report.history(home, name, 60), "events": report.events(home, name), "log": report.log(home, name, 200)}
        if route == "/api/jobs/run" and one("id").isdigit():
            try:
                return 200, run_detail(home, int(one("id")))
            except KeyError:
                return 404, {"error": f"no run {one('id')}"}
        if route == "/api/jobs/trouble":
            return 200, report.trouble(home)
        if route == "/api/jobs/day" and one("day"):
            try:
                return 200, report.day(home, one("day"))
            except ValueError:
                return 400, {"error": "the day is YYYY-MM-DD"}
        if route == "/api/jobs/text":
            return 200, text(home, one("what"), one("name"), int(one("lines") or 0) or 40)
        if route == "/api/jobs/alerts":
            after = int(one("after") or 0)
            store = Store(home)
            rows = store.read("SELECT id, at, job, text FROM events WHERE kind = 'alert' AND id > ? ORDER BY id", (after,))
            last = store.read("SELECT max(id) AS m FROM events")[0]["m"] or 0
            return 200, {"alerts": [dict(r) for r in rows], "last": last}
        return 404, {"error": "unknown route"}
    if method == "POST" and route == "/api/jobs/save":
        body = body or {}
        try:
            return 200, save(home, str(body.get("name") or ""), dict(body.get("values") or {}), list(body.get("clear") or []), str(body.get("who") or "SOPHIE")[:60])
        except (JobError, TypeError, ValueError, OSError) as exc:
            return 400, {"error": str(exc)}
    if method == "POST" and route == "/api/jobs/action":
        body = body or {}
        name, action, day, who = str(body.get("name") or ""), str(body.get("action") or ""), str(body.get("day") or ""), str(body.get("who") or "dashboard")
        if action not in ACTIONS:
            return 400, {"error": f"action is one of {', '.join(ACTIONS)}"}
        try:
            return 200, {"said": control.act(home, name, action, who[:60], day)}
        except (JobError, TypeError, ValueError, OSError) as exc:
            return 400, {"error": str(exc)}
    return 404, {"error": "unknown route"}


def _handler(home: Path, state: dict, port: int):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a) -> None:   # quiet
            pass

        def _json(self, code: int, obj) -> None:
            raw = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _host_ok(self) -> bool:
            return self.headers.get("Host", "") in (f"127.0.0.1:{port}", f"localhost:{port}")

        def do_GET(self) -> None:   # noqa: N802
            if not self._host_ok():
                return self._json(403, {"error": "forbidden host"})
            u = urlparse(self.path)
            try:
                self._json(*api(home, "GET", u.path, parse_qs(u.query), None, state))
            except Exception as exc:   # noqa: BLE001 - a broken request never stops the desk
                self._json(500, {"error": f"{type(exc).__name__}: {exc}"})

        def do_POST(self) -> None:   # noqa: N802
            try:
                length = max(0, min(int(self.headers.get("Content-Length", "0") or 0), 65536))
            except ValueError:
                length = 0
            raw = self.rfile.read(length) if length else b""
            if not self._host_ok():
                return self._json(403, {"error": "forbidden host"})
            ctype = self.headers.get("Content-Type", "").split(";")[0].strip().lower()
            origin = self.headers.get("Origin")
            # JSON only (a cross-site form needs no preflight), and same-origin when a browser says where it comes from.
            allowed = {f"http://127.0.0.1:{port}", f"http://localhost:{port}", *filter(None, os.environ.get("SOPHIE_DESK_ORIGINS", "").split(","))}
            if ctype != "application/json" or (origin and origin not in allowed):
                return self._json(403, {"error": "cross-origin or non-JSON request refused"})
            try:
                body = json.loads(raw.decode("utf-8") or "{}")
            except (ValueError, UnicodeDecodeError):
                return self._json(400, {"error": "invalid JSON body"})
            try:
                self._json(*api(home, "POST", urlparse(self.path).path, {}, body if isinstance(body, dict) else {}, state))
            except Exception as exc:   # noqa: BLE001
                self._json(500, {"error": f"{type(exc).__name__}: {exc}"})

    return Handler


def _restart() -> None:
    """A new desk process with the new code; this one ends. The lock and the port are free by the time it needs them."""
    cmd = [sys.executable, "-m", "jobdesk", "serve"]
    how = {"cwd": str(CODE.parent), "stdin": subprocess.DEVNULL, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    if os.name == "nt":
        flags = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
        try:
            subprocess.Popen(cmd, creationflags=flags | subprocess.CREATE_BREAKAWAY_FROM_JOB, **how)
        except OSError:
            subprocess.Popen(cmd, creationflags=flags, **how)
    else:
        subprocess.Popen(cmd, start_new_session=True, **how)


def serve(home: Path, port: int = PORT) -> tuple[int, str]:
    from jobdesk.desk import Desk, phone_alert

    log = Store(home).folder / "desk.log"

    def say(text: str) -> None:
        line = f"{datetime.now():%Y-%m-%d %H:%M:%S} {text}"
        print(line, flush=True)
        with log.open("a", encoding="utf-8") as f:
            f.write(line + "\n")

    def alert(text: str) -> None:
        say(f"ALERT {text}")
        phone_alert(text)

    stamp = code_stamp()
    state = {"desk": False, "code": f"{max(stamp.values()):.0f}" if stamp else "", "since": datetime.now().isoformat(timespec="seconds")}
    try:
        httpd = ThreadingHTTPServer(("127.0.0.1", port), _handler(home, state, port))
    except OSError as exc:
        say(f"not started: port {port} is taken ({exc}); another desk service runs?")
        return 1, f"port {port} is taken: another desk service runs (python -m jobdesk shows the board)"
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    desk = Desk(home, notify=alert)
    say(f"service up: API http://127.0.0.1:{port}/api/health, pid {os.getpid()}")
    try:
        while True:
            if not state["desk"]:
                state["desk"] = desk.start()
                if state["desk"]:
                    say("the desk runs here")
            if code_stamp() != stamp:
                say("new code: restarting (runs under way go on)")
                break
            time.sleep(LOOK)
    except KeyboardInterrupt:
        say("stopped by hand")
        return 0, "The desk service is closed."
    finally:
        desk.stop()
        httpd.shutdown()
        httpd.server_close()
    _restart()
    return 0, "restarted with new code"
