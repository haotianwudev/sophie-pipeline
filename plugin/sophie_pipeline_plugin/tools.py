"""The plugin's tools (* asks first): pipeline_status, pipeline_logs, pipeline_dry_run, pipeline_run*, pipeline_ask.
Every reply ends with the next step."""

from __future__ import annotations

import json
import subprocess

from sophie_pipeline_plugin import jobs

ASK_BEFORE = ["pipeline_run"]
AGENTS = ("sophie-core", "option-strategist", "quant")


def next_for(s: dict) -> str:
    """What to do about one job's state (shared by pipeline_status and the /pipeline card)."""
    st, sched = s.get("status") or {}, s.get("schedule") or {}
    if s.get("running"):
        return f"wait: {s['job']} is running; check again with pipeline_status or read pipeline_logs('{s['job']}')."
    if st.get("ok") is False or sched.get("status") in ("failed", "missed"):
        return (f"read pipeline_logs('{s['job']}')" + (f", then pipeline_dry_run('{s['job']}')" if s["dry_run"] else "")
                + "; tell the user what failed before any real run.")
    return ""


def make_tools(root, desk=jobs.read_desk, popen=subprocess.Popen, ask_runner=subprocess.run,
               as_of: str | None = None) -> list:
    """as_of: SOPHIE's point-in-time date; pipeline_ask then always asks as of it, whatever the model passes."""
    from langchain_core.tools import tool

    def one(name):
        return jobs.state(root, jobs.get(root, name), desk)

    @tool
    def pipeline_status(job: str = "") -> str:
        """The data pipeline's jobs (sophie-pipeline): for each one what it writes, its status file (how current its
        data is), the job on SOPHIE's job desk that runs it on a schedule (last result, next run), SOPHIE's last run of it
        and whether it is running.
        job: one job's name (then also what a real run replaces), or empty for all. Read-only."""
        try:
            rows = desk() if callable(desk) else desk  # the desk read once for all jobs
            states = [one(job)] if job else [jobs.state(root, j, rows) for j in jobs.load(root).values()]
        except jobs.JobError as exc:
            return f"Error: {exc}"
        lines = [f"{jobs.format_state(s)}\n  {s['about']}" + (f"\n  a real run replaces: {s['overwrites']}" if job else "") for s in states]
        todo = [n for n in (next_for(s) for s in states) if n]
        return "\n".join(lines) + "\nNext: " + (" ".join(todo) if todo else
                                                 "all jobs look fine; nothing to do unless the user asks.")

    @tool
    def pipeline_logs(job: str, lines: int = 80) -> str:
        """The last `lines` of a pipeline job's newest log (its scheduled log, or SOPHIE's latest run of it)."""
        try:
            text = jobs.log_tail(root, jobs.get(root, job), lines)
        except jobs.JobError as exc:
            return f"Error: {exc}"
        return (text or f"no log for {job} yet") + "\nNext: explain to the user what the log shows."

    @tool
    def pipeline_dry_run(job: str) -> str:
        """Run a pipeline job's dry run and wait for it: it checks the job end to end and writes nothing (only jobs
        with a dry run; see pipeline_status). Takes up to a few minutes."""
        try:
            r = jobs.dry_run(root, job)
        except jobs.JobError as exc:
            return f"Error: {exc}"
        j = jobs.get(root, job)
        nxt = (f"if the user wants it, pipeline_run('{job}', overwrites=...) (asks them first)" if j.writes != "cloud"
               else "it runs on Cloud Run; report what the dry run shows")
        return f"Dry run of {job}: exit {r['exit']}\n{r['output']}\nNext: {nxt}."

    @tool
    def pipeline_run(job: str, overwrites: str) -> str:
        """Start a REAL run of a pipeline job in the background (asks the user first). `overwrites` must repeat,
        word for word, what the job replaces as pipeline_status(job) shows it, so the user sees it in the approval.
        A `postgres` job changes what the Sophie website and app read: start one only when the user asked for
        that run. Refused for Cloud Run jobs and while the job is running."""
        try:
            r = jobs.start(root, job, overwrites, popen=popen, desk=desk)
        except jobs.JobError as exc:
            return f"Error: {exc}"
        return (f"Started {job} in the background (about {r['takes'] or '?'}); its output goes to {r['log']}.\n"
                f"Next: tell the user it started; check with pipeline_status('{job}') or pipeline_logs('{job}') "
                "when it should be done.")

    forced = as_of

    @tool
    def pipeline_ask(agent: str, question: str, as_of: str = "") -> str:
        """One question to a core Sophie agent in the pipeline's own environment: sophie-core (every data toolkit),
        option-strategist (option legs against real chains) or quant (SQL/GraphQL + analysis over market data and
        stored results). as_of: YYYY-MM-DD for point-in-time answers. Takes up to a few minutes."""
        if agent not in AGENTS:
            return f"Error: agent is one of {', '.join(AGENTS)}"
        cmd = [str(jobs.python_of(root)), "-m", "sophie_agent.ask", "--agent", agent, "--json"]
        when = forced or as_of
        cmd += ["--as-of", when] if when else []
        try:
            p = ask_runner([*cmd, question], cwd=root, capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=900, env=jobs._env())
        except subprocess.TimeoutExpired:
            return "Error: the core agent took over 15 minutes and was stopped."
        try:
            res = json.loads((p.stdout or "").strip().splitlines()[-1])
        except (ValueError, IndexError):
            tail = "\n".join(((p.stdout or "") + (p.stderr or "")).strip().splitlines()[-15:])
            return f"Error: the core agent failed (exit {p.returncode}):\n{tail}"
        return (f"{agent} answered:\n{res['answer']}\n"
                "Next: report the answer with its numbers exactly as given; never add numbers it did not return.")

    return [pipeline_status, pipeline_logs, pipeline_dry_run, pipeline_run, pipeline_ask]
