"""One question to a core Sophie agent, answered and printed, for SOPHIE's pipeline plugin (`pipeline_ask`):

    uv run python -m sophie_agent.ask --agent quant "newest SPX close in the DB?"          # the answer
    uv run python -m sophie_agent.ask --agent quant --json "..."                           # {"agent", "answer", "usage"}
    uv run python -m sophie_agent.ask --agent quant --as-of 2023-06-30 "..."               # point-in-time

The agent is the same as the `sophie-data` window's subagent of that name (deep/plugin.py:core_agent), on SOPHIE's
model from SOPHIE's own settings (~/sophie-code-cache/.env), so a local model is shared rather than loaded twice.
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid


def ask(agent: str, task: str, as_of: str | None = None) -> dict:
    from sophie_code.config import Settings, init_home, resolve_home
    from sophie_code.models import build_model

    from sophie_agent.deep.plugin import _runtime, core_agent

    init_home(resolve_home())
    settings = Settings()
    llm = build_model(settings)
    core = core_agent(agent, llm, settings.model, as_of)
    runtime = _runtime(as_of)
    out = core.invoke(task, context=runtime.root_context().child(), thread_id=f"sophie-ask-{uuid.uuid4().hex[:8]}")
    return {"agent": agent, "answer": out.get("output") or "(no answer)", "usage": runtime.root_run_ctx.usage.as_dict()}


def main(argv: list[str] | None = None) -> int:
    from sophie_agent.deep.plugin import CORE_SUBAGENTS

    ap = argparse.ArgumentParser(description="Ask a core Sophie agent one question.")
    ap.add_argument("--agent", default="sophie-core", choices=list(CORE_SUBAGENTS))
    ap.add_argument("--as-of", default=None, help="YYYY-MM-DD: point-in-time mode")
    ap.add_argument("--json", action="store_true", help="print {agent, answer, usage} as JSON")
    ap.add_argument("task")
    a = ap.parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    res = ask(a.agent, a.task, a.as_of)
    print(json.dumps(res, default=str) if a.json else res["answer"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
