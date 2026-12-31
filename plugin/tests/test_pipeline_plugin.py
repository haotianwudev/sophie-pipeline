"""Offline: a fake pipeline checkout in tmp_path (jobs.toml, scripts, status files), a fake schtasks, the plugin's
own python standing in for the pipeline's. No network, no real pipeline, no real SOPHIE home."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from sophie_pipeline_plugin import jobs, plugin, tools, viewer

JOBS = """
[jobs.chain]
about = "sync the chain"
run = ["scripts/chain.py"]
dry_run = ["scripts/chain.py", "--dry-run"]
writes = "local"
overwrites = "the local archive"
status = "data/status.json"
task = "fake-chain-task"
takes = "1 s"
timeout = 60

[jobs.upload]
about = "weekly upload"
run = ["scripts/upload.py"]
writes = "postgres"
overwrites = "Postgres tables prices, company_facts"
log = "upload.log"
task = "fake-upload-task"

[jobs.snapshot]
about = "cloud snapshot"
run = ["scripts/chain.py"]
dry_run = ["scripts/chain.py", "--dry-run"]
writes = "cloud"
overwrites = "cloud rows"
"""

SCRIPT = """import sys, pathlib
dry = "--dry-run" in sys.argv
print("dry run: nothing written" if dry else "real run")
if not dry:
    pathlib.Path("ran.txt").write_text("yes")
"""


def schtasks(state="Ready", result="0"):
    out = (f"Folder: \\\nHostName: X\nTaskName: \\fake\nNext Run Time: 12/25/2026 18:30:00\nStatus: {state}\n"
           f"Last Run Time: 12/24/2026 20:24:14\nLast Result: {result}\n")
    return lambda cmd, **kw: SimpleNamespace(stdout=out, returncode=0)


@pytest.fixture
def root(tmp_path, monkeypatch):
    r = tmp_path / "pipeline"
    (r / "scripts").mkdir(parents=True)
    (r / "jobs.toml").write_text(JOBS, encoding="utf-8")
    for s in ("chain.py", "upload.py"):
        (r / "scripts" / s).write_text(SCRIPT, encoding="utf-8")
    (r / "data").mkdir()
    (r / "data" / "status.json").write_text(json.dumps({"ok": False, "summary": "a day behind", "synced_at": "2026-12-24"}))
    (r / "upload.log").write_text("line 1\nERROR: db down\n", encoding="utf-8")
    monkeypatch.setattr(jobs, "python_of", lambda root: Path(sys.executable))
    monkeypatch.setattr(jobs, "ON_WINDOWS", True)
    monkeypatch.setenv("SOPHIE_PIPELINE_DIR", str(r))
    return r


def test_registry_loads_and_refuses_bad_entries(root):
    js = jobs.load(root)
    assert list(js) == ["chain", "upload", "snapshot"] and js["chain"].dry_run and js["upload"].dry_run is None
    with pytest.raises(jobs.JobError, match="no job"):
        jobs.get(root, "nope")
    (root / "jobs.toml").write_text('[jobs.bad]\nabout="x"\nrun=["missing.py"]\nwrites="local"\noverwrites="x"\n')
    with pytest.raises(jobs.JobError, match="not in the checkout"):
        jobs.load(root)
    (root / "jobs.toml").write_text('[jobs.bad]\nabout="x"\nrun=["scripts/chain.py"]\nwrites="s3"\noverwrites="x"\n')
    with pytest.raises(jobs.JobError, match="writes is one of"):
        jobs.load(root)


def test_state_reads_status_task_and_running(root):
    s = jobs.state(root, jobs.get(root, "chain"), schtasks())
    assert s["status"] == {"ok": False, "summary": "a day behind", "when": "2026-12-24"}
    assert s["task"]["last_result"] == "0" and s["task"]["next_run"].startswith("12/25") and s["running"] is None
    text = jobs.format_state(s)
    assert "NEEDS ATTENTION: a day behind" in text and "fake-chain-task" in text
    busy = jobs.state(root, jobs.get(root, "chain"), schtasks("Running"))
    assert "scheduled task fake-chain-task is running" in busy["running"]
    assert "ERROR: db down" in jobs.log_tail(root, jobs.get(root, "upload"))


def test_dry_run_writes_nothing_and_needs_one(root):
    r = jobs.dry_run(root, "chain")
    assert r["exit"] == 0 and "nothing written" in r["output"] and not (root / "ran.txt").exists()
    with pytest.raises(jobs.JobError, match="no dry run; a real run needs the user's approval"):
        jobs.dry_run(root, "upload")


def test_real_run_in_the_background_with_its_lock_and_record(root):
    with pytest.raises(jobs.JobError, match="repeat what upload replaces"):
        jobs.start(root, "upload", "prices", runner=schtasks())
    with pytest.raises(jobs.JobError, match="Cloud Run"):
        jobs.start(root, "snapshot", "cloud rows", runner=schtasks())
    with pytest.raises(jobs.JobError, match="running already"):
        jobs.start(root, "chain", "the local archive", runner=schtasks("Running"))
    lock = jobs.lock_file(root, jobs.get(root, "chain"))
    lock.parent.mkdir(parents=True)
    lock.write_text('{"started": "now", "log": "x.log"}')  # a run SOPHIE started and that has not ended
    with pytest.raises(jobs.JobError, match="SOPHIE started it at now"):
        jobs.start(root, "chain", "the local archive", runner=schtasks())
    lock.unlink()
    r = jobs.start(root, "chain", "the  local archive", runner=schtasks())  # spacing does not matter
    record = root / r["record"]
    for _ in range(100):
        if record.exists():
            break
        time.sleep(0.2)
    rec = json.loads(record.read_text())
    assert rec["exit"] == 0 and rec["job"] == "chain" and not lock.exists()
    assert (root / "ran.txt").read_text() == "yes" and "real run" in (root / r["log"]).read_text()
    assert jobs.last_run(root, jobs.get(root, "chain"))["exit"] == 0


def test_tools_reply_with_next_steps_and_ask_forces_as_of(root):
    asked = []

    def ask_runner(cmd, **kw):
        asked.append(cmd)
        return SimpleNamespace(stdout='{"agent": "quant", "answer": "Newest: 2026-12-24.", "usage": {}}', stderr="", returncode=0)

    started = []
    ts = {t.name: t for t in tools.make_tools(root, runner=schtasks(), popen=lambda *a, **k: started.append(a), ask_runner=ask_runner)}
    out = ts["pipeline_status"].invoke({})
    assert "Next: read pipeline_logs('chain'), then pipeline_dry_run('chain')" in out
    one, js = ts["pipeline_status"].invoke({"job": "chain"}), jobs.load(root)
    assert all(j.about in out for j in js.values())  # what each job is for
    assert f"a real run replaces: {js['chain'].overwrites}" in one  # the words pipeline_run asks for
    assert "ERROR: db down" in ts["pipeline_logs"].invoke({"job": "upload"})
    assert "Next: if the user wants it, pipeline_run" in ts["pipeline_dry_run"].invoke({"job": "chain"})
    assert ts["pipeline_run"].invoke({"job": "upload", "overwrites": "x"}).startswith("Error: overwrites must repeat")
    assert "Started upload in the background" in ts["pipeline_run"].invoke(
        {"job": "upload", "overwrites": "Postgres tables prices, company_facts"}) and started
    assert "Newest: 2026-12-24." in ts["pipeline_ask"].invoke({"agent": "quant", "question": "newest?"})
    assert ts["pipeline_ask"].invoke({"agent": "nobody", "question": "?"}).startswith("Error")
    pit = {t.name: t for t in tools.make_tools(root, runner=schtasks(), ask_runner=ask_runner, as_of="2023-06-30")}
    pit["pipeline_ask"].invoke({"agent": "quant", "question": "q", "as_of": "2026-01-01"})
    assert asked[-1][asked[-1].index("--as-of") + 1] == "2023-06-30"  # the session's date wins


def test_plugin_loads_its_command_and_the_point_in_time_subset(root, monkeypatch):
    monkeypatch.setattr(jobs, "scheduled_task", lambda name, runner=None: {"task": name, "state": "Ready",
                                                                           "last_run": "12/24", "last_result": "0"})
    p = plugin.load(SimpleNamespace(settings=SimpleNamespace(), as_of=None))
    assert p.name == "pipeline" and p.ask_before == ["pipeline_run"] and len(p.tools) == 5
    assert "never create, change or delete them" in p.prompt
    pit = plugin.load(SimpleNamespace(settings=SimpleNamespace(), as_of="2023-06-30"))
    assert {t.name for t in pit.tools} == {"pipeline_status", "pipeline_logs", "pipeline_ask"} and pit.ask_before == []

    class App:
        def __init__(self):
            self.out = []

        def plain(self, t):
            self.out.append(t)

        info = markdown = plain

    app, cmd = App(), p.commands[0]
    cmd.run(app, "")
    assert app.pipeline_listing == ["chain", "upload", "snapshot"] and "chain · local · ATTENTION" in app.out[-1]
    cmd.run(app, "2")
    assert "**Overwrites:** Postgres tables prices, company_facts" in app.out[-1] and "ERROR: db down" in app.out[-1]


def test_no_checkout_no_plugin(tmp_path, monkeypatch):
    monkeypatch.setenv("SOPHIE_PIPELINE_DIR", str(tmp_path / "nothing"))
    monkeypatch.setattr(jobs, "checkout", lambda explicit=None: None)
    assert plugin.load(SimpleNamespace(settings=SimpleNamespace(), as_of=None)) is None


def test_viewer_tab_routes_and_shared_header(root, monkeypatch):
    monkeypatch.setattr(jobs, "scheduled_task", lambda name, runner=None: None)
    code, data = viewer.api("/api/pipeline", {}, None, None)
    assert code == 200 and [j["job"] for j in data["jobs"]] == ["chain", "upload", "snapshot"]
    code, log = viewer.api("/api/pipeline/log", {"job": ["upload"]}, None, None)
    assert code == 200 and "db down" in log["log"]
    assert viewer.api("/api/pipeline/log", {"job": ["../x"]}, None, None)[0] == 400
    from sophie_code.extensions.viewer import tab_html

    t = viewer.tab()
    page = tab_html(t.name, t.body(), active=t.path)
    assert t.shared_header and page.count("<header>") == 1 and "<header>" not in viewer.BODY
