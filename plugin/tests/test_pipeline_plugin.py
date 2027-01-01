"""Offline: a fake pipeline checkout in tmp_path (jobs.toml, scripts, status files), a fake job desk, the plugin's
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
desk = "chain-desk"
takes = "1 s"
timeout = 60

[jobs.upload]
about = "weekly upload"
run = ["scripts/upload.py"]
writes = "postgres"
overwrites = "Postgres tables prices, company_facts"
log = "upload.log"
desk = "upload-desk"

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


def desk(status="ok"):
    """A fake of SOPHIE's job desk: the chain's desk job only (the upload's is missing)."""
    return {"chain-desk": {"name": "chain-desk", "status": status, "asof": "2026-12-24", "ended": "2026-12-24 20:24",
                           "next": "2026-12-25 18:30", "when": "every trading day, 18:30", "reason": "exit 1" if status == "failed" else ""}}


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
    monkeypatch.setattr(jobs, "read_desk", lambda: desk())  # never the real desk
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


def test_state_reads_status_the_desk_and_running(root):
    s = jobs.state(root, jobs.get(root, "chain"), desk())
    assert s["status"] == {"ok": False, "summary": "a day behind", "when": "2026-12-24"}
    assert s["schedule"]["status"] == "ok" and s["schedule"]["next"].startswith("2026-12-25") and s["running"] is None
    text = jobs.format_state(s)
    assert "NEEDS ATTENTION: a day behind" in text and "desk job chain-desk: ok for 2026-12-24" in text
    busy = jobs.state(root, jobs.get(root, "chain"), desk("running"))
    assert "desk job chain-desk is running" in busy["running"]
    gone = jobs.state(root, jobs.get(root, "upload"), desk())  # jobs.toml names a desk job that is not there
    assert gone["schedule"]["status"] == "not on the desk" and "not on the desk" in jobs.format_state(gone)
    assert jobs.state(root, jobs.get(root, "snapshot"), desk())["schedule"] is None  # not scheduled
    failed = jobs.state(root, jobs.get(root, "chain"), desk("failed"))
    assert "(exit 1)" in jobs.format_state(failed) and "pipeline_logs('chain')" in tools.next_for(failed)
    assert "ERROR: db down" in jobs.log_tail(root, jobs.get(root, "upload"))


def test_dry_run_writes_nothing_and_needs_one(root):
    r = jobs.dry_run(root, "chain")
    assert r["exit"] == 0 and "nothing written" in r["output"] and not (root / "ran.txt").exists()
    with pytest.raises(jobs.JobError, match="no dry run; a real run needs the user's approval"):
        jobs.dry_run(root, "upload")


def test_real_run_in_the_background_with_its_lock_and_record(root):
    with pytest.raises(jobs.JobError, match="repeat what upload replaces"):
        jobs.start(root, "upload", "prices", desk=desk())
    with pytest.raises(jobs.JobError, match="Cloud Run"):
        jobs.start(root, "snapshot", "cloud rows", desk=desk())
    with pytest.raises(jobs.JobError, match="running already"):
        jobs.start(root, "chain", "the local archive", desk=desk("running"))
    lock = jobs.lock_file(root, jobs.get(root, "chain"))
    lock.parent.mkdir(parents=True)
    lock.write_text('{"started": "now", "log": "x.log"}')  # a run SOPHIE started and that has not ended
    with pytest.raises(jobs.JobError, match="SOPHIE started it at now"):
        jobs.start(root, "chain", "the local archive", desk=desk())
    lock.unlink()
    r = jobs.start(root, "chain", "the  local archive", desk=desk())  # spacing does not matter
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
    ts = {t.name: t for t in tools.make_tools(root, desk=desk(), popen=lambda *a, **k: started.append(a), ask_runner=ask_runner)}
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
    pit = {t.name: t for t in tools.make_tools(root, desk=desk(), ask_runner=ask_runner, as_of="2023-06-30")}
    pit["pipeline_ask"].invoke({"agent": "quant", "question": "q", "as_of": "2026-01-01"})
    assert asked[-1][asked[-1].index("--as-of") + 1] == "2023-06-30"  # the session's date wins


def test_plugin_loads_its_command_and_the_point_in_time_subset(root, monkeypatch):
    monkeypatch.setattr(jobs, "read_desk", lambda: desk())
    p = plugin.load(SimpleNamespace(settings=SimpleNamespace(), as_of=None))
    assert p.name == "pipeline" and p.ask_before == ["pipeline_run"] and len(p.tools) == 5
    assert "job desk" in p.prompt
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
    monkeypatch.setattr(jobs, "read_desk", lambda: desk())
    code, data = viewer.api("/api/pipeline", {}, None, None)
    assert code == 200 and [j["job"] for j in data["jobs"]] == ["chain", "upload", "snapshot"]
    assert data["jobs"][0]["schedule"]["desk"] == "chain-desk" and data["jobs"][2]["schedule"] is None
    code, log = viewer.api("/api/pipeline/log", {"job": ["upload"]}, None, None)
    assert code == 200 and "db down" in log["log"]
    assert viewer.api("/api/pipeline/log", {"job": ["../x"]}, None, None)[0] == 400
    from sophie_code.extensions.viewer import tab_html

    t = viewer.tab()
    page = tab_html(t.name, t.body(), active=t.path)
    assert t.shared_header and page.count("<header>") == 1 and "<header>" not in viewer.BODY
