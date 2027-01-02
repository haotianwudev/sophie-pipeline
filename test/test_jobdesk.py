"""The job desk (jobdesk/): when jobs are due, in what order, retries, deadlines, restarts, the record, and the service."""

import json
import sqlite3
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from jobdesk import calendars, cli, control, desk as desk_mod, report, server, spec
from jobdesk.desk import Desk
from jobdesk.store import Store

UTC = timezone.utc


def at(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def job(name="j", **kw):
    return spec.Job(name=name, **{"run": ["x"], "cwd": "/", **kw})


def first(j, after, n=3):
    it = calendars.fires(j, at(after))
    return [(f.strftime("%Y-%m-%d %H:%M"), d.isoformat()) for f, d in (next(it) for _ in range(n))]


# ---- when ------------------------------------------------------------------------------------------------------

def test_trading_days_skip_holidays_and_close_early_on_half_days():
    pytest.importorskip("exchange_calendars")
    # Thanksgiving 2026 is Nov 26; Nov 27 closes at 13:00 New York.
    assert first(job(on="session", at="close+30"), "2026-11-25T12:00") == [
        ("2026-11-25 21:30", "2026-11-25"), ("2026-11-27 18:30", "2026-11-27"), ("2026-11-30 21:30", "2026-11-30")]
    # T+1: Friday's numbers on Monday, and the clock follows daylight saving.
    assert first(job(on="session", at="06:00", offset=1), "2026-10-30T12:00", 2) == [
        ("2026-11-02 11:00", "2026-10-30"), ("2026-11-03 11:00", "2026-11-02")]
    assert first(job(on="month_end", at="17:20", calendar="XSHG"), "2026-09-01T00:00", 2) == [
        ("2026-09-30 09:20", "2026-09-30"), ("2026-10-30 09:20", "2026-10-30")]
    assert first(job(on="month_start", at="09:00"), "2026-12-31T23:00", 1) == [("2027-01-04 14:00", "2027-01-04")]
    assert first(job(on="week_end", at="18:00"), "2026-12-21T00:00", 2) == [("2026-12-24 23:00", "2026-12-24"), ("2026-12-31 23:00", "2026-12-31")]
    assert calendars.last_day(job(on="month_end", at="17:20"), at("2026-12-15T00:00")) == date(2026, 11, 30)


def test_plain_days_and_cron():
    assert first(job(on="weekdays", at="08:00", tz="UTC"), "2026-12-31T09:00", 2) == [("2027-01-01 08:00", "2027-01-01"), ("2027-01-04 08:00", "2027-01-04")]
    assert first(job(on="sat", at="10:00", tz="America/New_York"), "2026-12-31T09:00", 1) == [("2027-01-02 15:00", "2027-01-02")]
    assert first(job(cron="*/30 9 * * mon-fri", tz="UTC"), "2026-12-31T09:10", 3) == [
        ("2026-12-31 09:30", "2026-12-31"), ("2027-01-01 09:00", "2027-01-01"), ("2027-01-01 09:30", "2027-01-01")]


def test_deadlines_on_the_clock_or_after_it_was_due():
    due, tz = at("2026-12-31T22:00"), calendars.ZoneInfo("America/New_York")   # 17:00 there
    assert calendars.deadline(job(due_by="18:30"), due, tz) == at("2026-12-31T23:30")
    assert calendars.deadline(job(due_by="02:00"), due, tz) == at("2027-01-01T07:00")
    assert calendars.deadline(job(due_by="+90"), due, tz) == at("2026-12-31T23:30")


@pytest.mark.parametrize("fields, says", [
    ({"run": []}, "run is missing"), ({"cwd": "here"}, "full path"), ({"on": "sometimes", "at": "09:00"}, "on is one of"),
    ({"on": "session"}, "at is missing"), ({"on": "daily", "at": "close+5"}, "trading-day rule"), ({"cron": "0 9 * * 1"}, "names"),
    ({"cron": "0 9 * *"}, "five fields"), ({"cron": "0 9 * * *", "on": "daily", "at": "09:00"}, "either cron"), ({"tz": "Mars/Base"}, "no time zone"),
    ({"on": "session", "at": "09:00", "calendar": "XXXX"}, "no exchange calendar"), ({"after": ["ghost"]}, "not a job"), ({"after": ["j"]}, "circle"),
    ({"retries": "3"}, "whole number"), ({"offset": 1, "on": "daily", "at": "09:00"}, "trading days"), ({"sla": "x"}, "no such field"),
])
def test_a_job_that_cannot_work_is_refused_with_what_to_change(fields, says):
    with pytest.raises(spec.JobError, match=says):
        jobs = {"j": spec.make("j", {"run": ["x"], "cwd": str(Path.cwd()), **fields})}
        spec.check(jobs)


# ---- the desk, with a clock and workers of our own -----------------------------------------------------------------

class Fake:
    """A desk whose time and runs the test decides."""

    def __init__(self, home, now="2026-12-30T12:00"):
        self.home, self.now, self.said, self.started, self.living = home, at(now), [], [], set()
        self.open()

    def open(self):
        self.desk = Desk(self.home, notify=self.said.append, clock=lambda: self.now, spawn=self._spawn, alive=lambda store, run: run in self.living)

    def _spawn(self, store, run):
        self.started.append((json.loads(store.file(run, "job").read_text())["command"], run))
        self.living.add(run)

    def to(self, text):
        self.now = at(text)
        self.desk._todo |= set(self.desk.jobs)   # what APScheduler's triggers do
        self.desk.step()

    def end(self, result="ok", detail="", run=None):
        run = run or self.started[-1][1]
        self.living.discard(run)
        self.desk.store.file(run, "done").write_text(json.dumps({"result": result, "detail": detail, "ended": self.now.isoformat()}))
        self.desk.step()

    def status(self, name):
        return [(d["asof"], d["status"]) for d in self.desk.store.read("SELECT * FROM due WHERE job = ? ORDER BY id", (name,))]


@pytest.fixture
def home(tmp_path):
    return tmp_path / "home"


def desk_with(home, **jobs):
    spec.change(home, lambda have: have.update({n.replace("_", "-"): job(n.replace("_", "-"), run=["run", n, "{date}"], cwd=str(home.parent), tz="UTC", **kw)
                                                for n, kw in jobs.items()}))
    f = Fake(home)
    f.desk.step()
    return f


def test_a_new_job_waits_for_its_time_and_runs_once_for_its_day(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"))
    assert f.started == []
    f.to("2026-12-30T18:00")
    f.to("2026-12-30T18:01")
    assert [c for c, _ in f.started] == [["run", "prices", "2026-12-30"]] and f.status("prices") == [("2026-12-30", "running")]
    f.end()
    assert f.status("prices") == [("2026-12-30", "ok")] and f.said == []


def test_followers_wait_for_the_same_day_and_a_failure_holds_them_up(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"), signals=dict(after=["prices"]), report=dict(after=["signals"], due_by="20:00"))
    f.to("2026-12-30T18:00")
    assert len(f.started) == 1 and f.status("report") == [("2026-12-30", "waiting")]
    f.end("failed", "exit 1")
    assert f.said == ["FAILED prices for 2026-12-30 (exit 1). It holds up signals. /jobs log prices"]
    assert len(f.started) == 1 and "waiting for prices (failed)" in report.board_text(home)
    f.to("2026-12-30T20:01")
    assert "LATE report for 2026-12-30" in f.said[1]
    control.act(home, "prices", "run", "user", "2026-12-30")   # repaired: the rest goes on by itself
    f.desk.step()
    f.end()
    assert f.started[-1][0][1] == "signals" and f.said[2:] == []
    f.end()
    f.end()
    assert f.status("report") == [("2026-12-30", "ok")] and f.said[2:] == ["DONE report for 2026-12-30, after the earlier alert"]


def test_retries_wait_and_then_give_up_with_one_alert(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00", retries=1, retry_wait=5))
    f.to("2026-12-30T18:00")
    f.end("failed", "exit 1")
    f.to("2026-12-30T18:04")
    assert len(f.started) == 1 and f.said == [] and "try 2 of 2 follows" in report.board_text(home)
    f.to("2026-12-30T18:05")
    assert len(f.started) == 2
    f.end("failed", "exit 1")
    assert f.status("prices") == [("2026-12-30", "failed")] and len(f.said) == 1 and "2 tries" in f.said[0]


def test_jobs_that_share_a_lock_take_turns(home):
    f = desk_with(home, a=dict(on="daily", at="18:00", locks=["cn"]), b=dict(on="daily", at="18:00", locks=["cn"]), c=dict(on="daily", at="18:00"))
    f.to("2026-12-30T18:00")
    assert {c[1] for c, _ in f.started} == {"a", "c"} and "waiting for the lock cn" in report.board_text(home)
    f.end(run=next(r for c, r in f.started if c[1] == "a"))
    assert f.started[-1][0][1] == "b"


def test_a_restart_picks_up_a_running_job_and_never_starts_it_twice(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"))
    f.to("2026-12-30T18:00")
    f.open()   # SOPHIE restarted for new code
    f.to("2026-12-30T18:02")
    assert len(f.started) == 1 and f.status("prices") == [("2026-12-30", "running")]
    f.end()
    assert f.status("prices") == [("2026-12-30", "ok")]


def test_a_run_whose_process_died_is_a_failure(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"))
    f.to("2026-12-30T18:00")
    f.living.clear()
    f.to("2026-12-30T18:00:10")
    assert f.status("prices") == [("2026-12-30", "running")]   # it may still be starting
    f.to("2026-12-30T18:01")
    assert f.status("prices") == [("2026-12-30", "failed")] and "ended without a result" in f.said[0]


def test_days_missed_while_closed(home):
    f = desk_with(home, latest=dict(on="daily", at="18:00"), every=dict(on="daily", at="18:00", catch_up="all"), never=dict(on="daily", at="18:00", catch_up="none"))
    f.open()
    f.desk.step()
    f.to("2027-01-02T09:00")
    assert f.status("latest") == [("2026-12-30", "missed"), ("2026-12-31", "missed"), ("2027-01-01", "running")]
    assert f.status("every") == [("2026-12-30", "running"), ("2026-12-31", "waiting"), ("2027-01-01", "waiting")]
    assert [s for _, s in f.status("never")] == ["missed"] * 3 and len(f.said) == 1 and "MISSED never for 2027-01-01" in f.said[0]


def test_a_changed_schedule_starts_afresh_and_a_broken_file_changes_nothing(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"))
    control.save(home, "prices", {"at": "11:00"}, "user")
    f.to("2026-12-30T12:05")
    assert f.status("prices") == []   # 11:00 had passed when it was changed
    good = spec.path_of(home).read_text()
    spec.path_of(home).write_text("{oops")
    f.to("2026-12-31T11:00")
    f.to("2026-12-31T11:01")
    assert len(f.started) == 1 and len(f.said) == 1 and "the jobs run as before" in f.said[0]
    spec.path_of(home).write_text(good)
    f.to("2026-12-31T11:02")
    assert len(f.started) == 1


def test_hold_stop_and_remove(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00", retries=3), signals=dict(after=["prices"]))
    assert "on hold" in control.act(home, "prices", "hold", "user")
    f.to("2026-12-30T18:00")
    assert f.started == [] and f.status("prices") == [("2026-12-30", "held")]
    control.act(home, "prices", "run", "user", "2026-12-29")   # asked for by name: runs although on hold
    f.desk.step()
    assert f.started[-1][0] == ["run", "prices", "2026-12-29"]
    with pytest.raises(spec.JobError, match="running for 2026-12-29 already"):
        control.act(home, "prices", "run", "user", "2026-12-29")
    control.act(home, "prices", "stop", "user")
    assert f.desk.store.file(f.started[-1][1], "stop").exists()
    f.end("stopped", "stopped on request")
    assert f.status("prices")[-1] == ("2026-12-29", "stopped") and len(f.started) == 1   # no retry
    with pytest.raises(spec.JobError, match="signals waits for prices"):
        control.act(home, "prices", "remove", "user")
    control.act(home, "signals", "remove", "user")
    control.act(home, "prices", "remove", "user")
    assert spec.load(home) == {} and report.history(home, "prices")


def test_the_event_log_says_who_and_cannot_be_changed(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"))
    control.act(home, "prices", "hold", "Ada")
    assert report.events(home, "prices")[0]["who"] == "Ada"
    with f.desk.store.open() as db:
        for sql in ("DELETE FROM events", "UPDATE events SET who = 'x'"):
            with pytest.raises(sqlite3.DatabaseError, match="never changed"):
                db.execute(sql)


def test_the_board_shows_chains_their_record_and_what_comes_next(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"), signals=dict(after=["prices"]), archive=dict(on="daily", at="19:00"))
    f.to("2026-12-30T18:00")
    f.now = at("2026-12-30T18:04")
    f.end()
    f.end("failed", "exit 1")
    b = report.board(home, f.now)
    assert [(r["name"], r["depth"], r["done"], r["of"], r["usual"]) for r in b["jobs"]] == [
        ("prices", 0, 1, 1, "4 min"), ("signals", 1, 0, 1, ""), ("archive", 0, 0, 0, "")]   # the chain in trouble first
    assert report.headline(b["jobs"]) == "1 needs you: signals · 1 done"
    assert report.lines(b["jobs"])[1].startswith("✗ └ signals  failed") and report.trouble(home) == {"failed": 1, "late": 0, "running": 0}
    g = report.grid(home, ahead=0)   # past days only
    assert g["days"] == ["2026-12-30"] and g["planned"] == []
    assert {n: {d: (c["status"], c["late"], c["tries"]) for d, c in v.items()} for n, v in g["cells"].items()} == {
        "prices": {"2026-12-30": ("ok", False, 1)}, "signals": {"2026-12-30": ("failed", False, 1)}}
    coming = report.upcoming(home, f.now, days=1)
    assert [(u["name"], u["then"]) for u in coming] == [("archive", []), ("prices", ["signals"])]


def test_times_as_a_person_says_them():
    now = datetime(2026, 12, 30, 12).astimezone()
    say = lambda *d: report.near(datetime(*d).astimezone(), now)  # noqa: E731
    assert (say(2026, 12, 30, 16, 30), say(2026, 12, 31, 9), say(2027, 1, 4, 16, 30)) == ("today 16:30", "tomorrow 09:00", "Mon 4 Jan 16:30")
    assert (report.span(90), report.span(300), report.span(7500)) == ("90 s", "5 min", "2 h 5 min")


# ---- the real thing: APScheduler, a worker in its own process --------------------------------------------------------

def wait(until, seconds=30):
    end = time.monotonic() + seconds
    while not until():
        assert time.monotonic() < end, "it took too long"
        time.sleep(0.1)


@pytest.fixture
def live(home, monkeypatch):
    monkeypatch.setattr(desk_mod, "TICK", 0.3)
    desks = []

    def start():
        d = Desk(home, notify=lambda text: said.append(text))
        ok = d.start()
        if ok:
            desks.append(d)
        return d if ok else None

    said: list = []
    yield SimpleNamespace(start=start, said=said, last=lambda name: (Store(home).read("SELECT * FROM due WHERE job = ? ORDER BY id DESC", (name,)) or [None])[0])
    for d in desks:
        d.stop()


def script(home, name, code):
    path = home.parent / f"{name}.py"
    path.write_text(code, encoding="utf-8")
    return {"run": [sys.executable, str(path), "{date}"], "cwd": str(home.parent)}


def test_live_apscheduler_starts_a_job_when_it_is_due(home, live, monkeypatch):
    def fires(j, after):   # every second
        moment = after.astimezone(UTC).replace(microsecond=0)
        while True:
            moment += timedelta(seconds=1)
            yield moment, moment.date()

    control.save(home, "clock", {**script(home, "clock", "import sys; print('day', sys.argv[1])"), "on": "daily", "at": "18:00", "tz": "UTC"}, "test")
    monkeypatch.setattr(calendars, "fires", fires)
    assert live.start() is not None and live.start() is None   # one desk per home
    wait(lambda: any(d["status"] == "ok" for d in Store(home).read("SELECT * FROM due WHERE job = 'clock'")))
    assert "day 20" in report.log(home, "clock") and live.said == []


def test_live_restart_stop_and_output_check(home, live):
    control.save(home, "slow", {**script(home, "slow", "import time; time.sleep(2); open('out.txt', 'w').write('x')"), "outputs": ["out.txt"]}, "test")
    control.save(home, "empty", {**script(home, "empty", "pass"), "outputs": ["none-{yyyymmdd}.csv"]}, "test")
    control.save(home, "forever", script(home, "forever", "import time; time.sleep(600)"), "test")
    first = live.start()
    for name in ("slow", "empty", "forever"):
        control.act(home, name, "run", "test", "2026-12-30")
    wait(lambda: all((live.last(n) or {}).get("status") in ("running", "failed") for n in ("slow", "forever")))
    first.stop()                       # SOPHIE closes; the jobs go on
    wait(lambda: (home.parent / "out.txt").exists())
    assert live.last("slow")["status"] == "running"
    assert live.start() is not None    # she is back, and finds the result
    wait(lambda: live.last("slow")["status"] == "ok" and live.last("empty")["status"] == "failed")
    assert "did not write none-20261230.csv" in live.last("empty")["reason"]
    control.act(home, "forever", "stop", "test")
    wait(lambda: live.last("forever")["status"] == "stopped")


# ---- SOPHIE's side -----------------------------------------------------------------------------------------------

def test_the_command_line(home, tmp_path):
    control.save(home, "prices", {"run": ["python", "p.py", "{date}"], "cwd": str(tmp_path), "on": "weekdays", "at": "18:00", "tz": "UTC"}, "user")
    assert cli.run(["hold", "prices", "--from", "agy"], home)[0] == 0 and report.events(home)[0]["who"] == "agy"
    assert cli.run(["release", "prices", "--from", "agy"], home)[0] == 0
    assert cli.run(["save", "two", json.dumps({"run": ["x"], "cwd": str(tmp_path), "after": ["prices"]})], home) == (0, "two is scheduled: after prices.")
    assert cli.run(["save", "two", "{"], home)[0] == 1 and cli.run(["show", "two"], home)[0] == 0
    assert "starts for 2026-12-30" in cli.run(["run", "prices", "2026-12-30"], home)[1]


def test_the_service_api_shows_the_board_one_run_and_takes_actions(home, tmp_path):
    control.save(home, "prices", {"run": ["x"], "cwd": str(tmp_path), "on": "daily", "at": "18:00", "tz": "UTC"}, "user")
    control.save(home, "signals", {"run": ["x"], "cwd": str(tmp_path), "after": ["prices"]}, "user")
    st = {"desk": True}
    code, data = server.api(home, "GET", "/api/jobs", {}, None, st)
    assert code == 200 and [j["name"] for j in data["jobs"]] == ["prices", "signals"] and data["upcoming"]
    code, said = server.api(home, "POST", "/api/jobs/action", {}, {"name": "prices", "action": "run", "day": "2026-12-30", "who": "dashboard"}, st)
    assert code == 200 and "Then, each after the jobs it waits for: signals." in said["said"]
    assert report.events(home)[0]["who"] == "dashboard"
    assert server.api(home, "POST", "/api/jobs/action", {}, {"name": "prices", "action": "remove"}, st)[0] == 400   # signals waits for it
    assert server.api(home, "POST", "/api/jobs/action", {}, {"name": "prices", "action": "delete"}, st)[0] == 400
    assert server.api(home, "POST", "/api/jobs/action", {}, {"name": "ghost", "action": "run"}, st)[0] == 400
    with Store(home).open() as db:   # a run with its log in the cache folder's jobs/runs
        due = db.execute("SELECT id FROM due WHERE job = 'prices'").fetchone()["id"]
        run = db.execute("INSERT INTO runs (due, job, attempt, command, started) VALUES (?, 'prices', 1, ?, '2026-12-30T18:00:00+00:00')",
                         (due, json.dumps(["x", "2026-12-30"]))).lastrowid
    Store(home).file(run, "log").write_text("line 1\nline 2\n", encoding="utf-8")
    code, one = server.api(home, "GET", "/api/jobs/run", {"id": [str(run)]}, None, st)
    assert code == 200 and one["log"].endswith("line 2") and one["asof"] == "2026-12-30" and one["command"] == "x 2026-12-30"
    assert server.api(home, "GET", "/api/jobs/run", {"id": ["999"]}, None, st)[0] == 404
    assert server.api(home, "GET", "/api/health", {}, None, st)[1]["desk"] is True
    t = server.api(home, "GET", "/api/jobs/text", {"what": ["board"]}, None, st)[1]
    assert t["names"] == ["prices", "signals"] and "prices" in t["text"] and "job desk is not running" in t["desk_line"]
    assert server.api(home, "GET", "/api/jobs/text", {"what": ["card"], "name": ["prices"]}, None, st)[1]["text"].startswith("**prices**")
    saved = server.api(home, "POST", "/api/jobs/save", {}, {"name": "prices", "values": {"retries": 2, "due_by": "19:00"}, "who": "SOPHIE"}, st)[1]
    assert saved["said"].startswith("prices is changed: daily 18:00 UTC.") and spec.load(home)["prices"].due_by == "19:00"
    server.api(home, "POST", "/api/jobs/save", {}, {"name": "prices", "values": {}, "clear": ["due_by"]}, st)
    assert spec.load(home)["prices"].due_by == "" and spec.load(home)["prices"].retries == 2
    assert server.api(home, "POST", "/api/jobs/save", {}, {"name": "bad", "values": {"run": ["x"], "cwd": "rel"}}, st)[0] == 400
    with Store(home).open() as db:
        db.execute("INSERT INTO events (at, job, kind, who, text) VALUES ('2026-12-30T19:00:00+00:00', 'prices', 'alert', 'desk', 'FAILED prices')")
    a = server.api(home, "GET", "/api/jobs/alerts", {"after": ["0"]}, None, st)[1]
    assert [x["text"] for x in a["alerts"]] == ["FAILED prices"] and a["last"] >= a["alerts"][0]["id"]
    assert server.api(home, "GET", "/api/jobs/alerts", {"after": [str(a["last"])]}, None, st)[1]["alerts"] == []


def test_the_service_over_http_refuses_other_hosts_and_origins(home, tmp_path):
    import threading
    import urllib.request
    from http.server import ThreadingHTTPServer

    control.save(home, "prices", {"run": ["x"], "cwd": str(tmp_path), "on": "daily", "at": "18:00", "tz": "UTC"}, "user")
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), server._handler(home, {"desk": False}, 0))
    port = httpd.server_address[1]
    httpd.RequestHandlerClass = server._handler(home, {"desk": False}, port)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{port}"
        assert json.load(urllib.request.urlopen(base + "/api/jobs"))["jobs"][0]["name"] == "prices"

        def post(body, **headers):
            req = urllib.request.Request(base + "/api/jobs/action", data=json.dumps(body).encode(), method="POST",
                                         headers={"Content-Type": "application/json", **headers})
            try:
                return urllib.request.urlopen(req).status
            except urllib.error.HTTPError as e:
                return e.code
        assert post({"name": "prices", "action": "hold"}, Origin="http://evil.example") == 403
        assert post({"name": "prices", "action": "hold"}) == 200 and spec.load(home)["prices"].hold
        req = urllib.request.Request(base + "/api/jobs", headers={"Host": "evil.example"})
        with pytest.raises(urllib.error.HTTPError):
            urllib.request.urlopen(req)
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_new_code_is_seen(tmp_path, monkeypatch):
    monkeypatch.setattr(server, "CODE", tmp_path)
    (tmp_path / "a.py").write_text("x = 1")
    before = server.code_stamp()
    import os
    os.utime(tmp_path / "a.py", (time.time() + 5, time.time() + 5))
    assert server.code_stamp() != before


def settle(f, result="ok", detail=""):
    """End every running run with `result`, again and again, until nothing runs."""
    while f.living:
        for run in sorted(f.living):
            f.end(result, detail, run)


def test_a_run_asked_for_brings_the_chain_after_it_and_each_waits_for_its_own(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"), values=dict(after=["prices"]), record=dict(after=["values"]),
              extra=dict(after=["prices"]))
    f.to("2026-12-30T18:00")
    settle(f)
    assert f.status("record") == [("2026-12-30", "ok")]
    said = control.act(home, "prices", "run", "user", "2026-12-30")   # the day again, e.g. its prices were late
    assert "Then, each after the jobs it waits for: values, record, extra." in said
    f.desk.step()
    assert f.started[-1][0][1] == "prices" and f.status("record")[-1] == ("2026-12-30", "waiting")
    assert "waiting for values" in report.board_text(home)   # not its older ok: the newest row of values counts
    n = len(f.started)
    f.end("failed", "prices not out")
    assert len(f.started) == n   # nothing after prices starts
    control.act(home, "prices", "run", "user", "2026-12-30")
    f.desk.step()
    settle(f)
    assert sorted(c[0][1] for c in f.started[n:]) == ["extra", "prices", "record", "values"]
    assert f.status("record")[-1] == ("2026-12-30", "ok") and f.status("extra")[-1] == ("2026-12-30", "ok")


def test_the_dashboard_sees_runs_planned_days_and_any_one_day(home):
    f = desk_with(home, prices=dict(on="daily", at="18:00"), signals=dict(after=["prices"]))
    f.to("2026-12-30T18:00")
    settle(f)
    now = at("2026-12-30T19:00")
    g = report.grid(home, now=now)
    cell = g["cells"]["prices"]["2026-12-30"]
    assert cell["status"] == "ok" and cell["run"] == f.started[0][1]   # the run whose log a click opens
    assert g["planned"][:2] == ["2026-12-31", "2027-01-01"] and g["days"][-len(g["planned"]):] == g["planned"]
    assert g["cells"]["prices"]["2026-12-31"]["status"] == "planned" and g["cells"]["signals"]["2026-12-31"]["after"]
    assert report.history(home, "signals")[0]["run"] == f.started[1][1]
    done = {r["name"]: r for r in report.day(home, "2026-12-30", now)["jobs"]}
    assert done["prices"]["status"] == "ok" and done["signals"]["run"] == f.started[1][1]
    coming = {r["name"]: r for r in report.day(home, "2027-01-04", now)["jobs"]}
    assert coming["prices"]["status"] == "planned" and coming["prices"]["reason"].startswith("due 2027-01-0")
    assert coming["signals"]["reason"] == "after prices"
    assert server.api(home, "GET", "/api/jobs/day", {"day": ["2026-12-30"]}, None, {})[1]["day"] == "2026-12-30"
    assert server.api(home, "GET", "/api/jobs/day", {"day": ["soon"]}, None, {})[0] == 400


def test_a_trading_day_job_is_not_due_on_a_holiday(home, tmp_path):
    control.save(home, "close", {"run": ["x"], "cwd": str(tmp_path), "on": "session", "at": "18:00", "calendar": "XNYS"}, "user")
    now = at("2026-12-30T12:00")
    assert {r["name"]: r for r in report.day(home, "2027-01-01", now)["jobs"]}["close"]["reason"] == "not a day for it"   # New Year
    assert {r["name"]: r for r in report.day(home, "2026-12-31", now)["jobs"]}["close"]["status"] == "planned"


def test_a_job_with_a_deadline_alerts_only_when_its_day_is_late(home):
    """With due_by, a final failure is recorded at once but alerted only at the deadline, once; a retry that
    repairs it before then sends nothing."""
    f = desk_with(home, prices=dict(on="daily", at="18:00", due_by="+1440"), quick=dict(on="daily", at="18:00", due_by="+1440", retries=1, retry_wait=60))
    f.to("2026-12-30T18:00")
    for run in [r for c, r in f.started]:
        f.end("failed", "exit 1", run=run)
    assert f.status("prices") == [("2026-12-30", "failed")] and f.said == []
    f.to("2026-12-30T19:00")
    f.end()   # quick's retry works: never alerted
    f.to("2026-12-31T17:59")
    assert f.said == []
    f.to("2026-12-31T18:01")
    assert len(f.said) == 1 and f.said[0].startswith("LATE prices for 2026-12-30") and "failed (exit 1)" in f.said[0]
    f.to("2026-12-31T19:00")
    assert len(f.said) == 1


def test_a_missed_day_of_a_job_with_a_deadline_alerts_at_the_deadline(home):
    f = desk_with(home, never=dict(on="daily", at="18:00", catch_up="none", due_by="+1440"))
    f.open()
    f.desk.step()
    f.to("2027-01-02T09:00")
    assert [s for _, s in f.status("never")] == ["missed"] * 3 and f.said == []
    f.to("2027-01-02T18:01")
    assert len(f.said) == 1 and "LATE never for 2027-01-01" in f.said[0] and "missed" in f.said[0]
