"""SOPHIE plugin entry point (`sophie_code.plugins` group): the data pipeline's jobs from any SOPHIE window. Off when
there is no pipeline checkout (jobs.toml) or its .venv is missing."""

from __future__ import annotations

from sophie_pipeline_plugin import jobs
from sophie_pipeline_plugin.tools import ASK_BEFORE, make_tools, next_for

PROMPT = """## The data pipeline (the pipeline_* tools)
sophie-pipeline feeds the Sophie website and app (Postgres), SOPHIE's own datasets (the SPX chain archive) and the
free China A-share and Hong Kong files for research (the china-* jobs, under SOPHIE_QUANT_DATA).
- When research needs data that is missing or old, look here for a job before writing a new download script.
- Before work that needs recent data, and when data looks stale, `pipeline_status`; read `pipeline_logs` for a failed job.
- To check a job without writing anything: `pipeline_dry_run`. A real run is `pipeline_run` (the user approves it).
  Start a `postgres` job only when the user asked for that run, even in auto mode.
- For a question about Sophie's data (the DB, chains, stored results) from here: `pipeline_ask`.
- Schedules live on SOPHIE's job desk (jobs_view, job_save, job_action), not here: a job that runs on a schedule names its
  desk job, and pipeline_status shows that job's last result and next run."""


def _command(root):
    from sophie_code.extensions.plugins import list_command

    def rows(arg):
        out = []
        desk = jobs.read_desk()
        for j in jobs.load(root).values():
            if arg and arg.lower() not in f"{j.name} {j.about} {j.writes}".lower():
                continue
            s = jobs.state(root, j, desk)
            st = s["status"] or {}
            flag = "running" if s["running"] else ("OK" if st.get("ok") else "ATTENTION" if st.get("ok") is False else "·")
            last = (s["schedule"] or {}).get("ended", "") or ((s["last_sophie_run"] or {}).get("ended", ""))
            out.append((j.name, f"{j.name} · {j.writes} · {flag} · last {last or '—'}"))
        return out

    def card(name):
        s = jobs.state(root, jobs.get(root, name))
        tail = jobs.log_tail(root, jobs.get(root, name), 15)
        nxt = next_for(s)
        return (f"{jobs.format_state(s)}\n\n{s['about']}\n\n**Overwrites:** {s['overwrites']}"
                + (f"\n\n**Next:** {nxt}" if nxt else "") + (f"\n\n```\n{tail}\n```" if tail else ""))

    def status(app):
        app.submit("Check the data pipeline with pipeline_status and tell me what needs attention.",
                   shown="/pipeline status")

    return list_command("/pipeline", "[n | status | <words>]", "the data pipeline's jobs: state, last runs, logs",
                        rows=rows, card=card, hint="type a number for a job's card · /pipeline status",
                        empty="no pipeline jobs match", actions={"status": status})


def load(ctx):
    from sophie_code.extensions import plugins

    plugins.require_api(1, "sophie-pipeline-plugin")
    root = jobs.checkout()
    if root is None or not jobs.python_of(root).is_file():
        return None
    tools = make_tools(root, as_of=ctx.as_of)
    if ctx.as_of:  # point-in-time: status and the core agent's clamped answers only
        tools = [t for t in tools if t.name in ("pipeline_status", "pipeline_logs", "pipeline_ask")]
    return plugins.Plugin(name="pipeline", tools=tools, ask_before=[] if ctx.as_of else list(ASK_BEFORE),
                          prompt=PROMPT, commands=[_command(root)], banner=f"pipeline  {root}")
