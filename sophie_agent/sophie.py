#!/usr/bin/env python
"""SOPHIE — personal terminal agent (deepagents on top of the core Sophie agent).

Usage (from the sophie-pipeline root, or via the `sophie` launcher):
    poetry run python sophie_agent/sophie.py                       # interactive TUI in the current dir
    poetry run python sophie_agent/sophie.py --cwd F:/workspace/sophie-desk
    poetry run python sophie_agent/sophie.py -n "summarise today's SPX chain"   # one task, no UI
    poetry run python sophie_agent/sophie.py --as-of 2023-06-30   # point-in-time (shell disabled)
    poetry run python sophie_agent/sophie.py --model claude-sonnet-5 --provider Anthropic
    poetry run python sophie_agent/sophie.py --auto-approve       # don't ask before edits/shell
"""

import argparse
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from langchain_core.messages import AIMessage, HumanMessage  # noqa: E402
from langgraph.types import Command  # noqa: E402

from sophie_agent import DEFAULT_CONFIG, AgentRuntime, RunContext  # noqa: E402
from sophie_agent.deep import build_sophie  # noqa: E402
from sophie_agent.deep.tui import checkpointer_for, new_thread_id, run_tui  # noqa: E402


def run_once(sophie, checkpointer, task: str, auto_approve: bool, quiet: bool) -> int:
    """Non-interactive: run one task on a fresh thread, print the final answer. Gated tools
    (edits, shell) are rejected unless --auto-approve."""
    cfg = {"configurable": {"thread_id": new_thread_id()}, "recursion_limit": 300}
    payload = {"messages": [HumanMessage(content=task)]}
    while True:
        interrupt = None
        for ns, mode, data in sophie.graph.stream(payload, cfg, stream_mode=["updates", "custom"], subgraphs=True):
            if mode == "custom" and not quiet and isinstance(data, dict) and "tool" in data:
                print(f"  ⎿ {data['subagent']} · {data['tool']}", file=sys.stderr)
            if mode != "updates":
                continue
            for node, upd in (data or {}).items():
                if node == "__interrupt__":
                    interrupt = upd[0].value
                elif not ns and not quiet and isinstance(upd, dict):
                    msgs = upd.get("messages", []) or []
                    for m in getattr(msgs, "value", msgs):
                        for tc in getattr(m, "tool_calls", None) or []:
                            print(f"● {tc['name']}", file=sys.stderr)
        if not interrupt:
            break
        n = len(interrupt.get("action_requests", []))
        decision = {"type": "approve"} if auto_approve else {
            "type": "reject",
            "message": "Non-interactive run: edits and shell are not approved.",
        }
        payload = Command(resume={"decisions": [decision] * n})
    msgs = sophie.graph.get_state(cfg).values.get("messages", [])
    final = next((m for m in reversed(msgs) if isinstance(m, AIMessage) and m.text), None)
    print(final.text if final else "")
    return 0


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="replace")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-n", "--non-interactive", metavar="TASK", help="Run one task without the UI.")
    p.add_argument("-q", "--quiet", action="store_true", help="With -n: print only the answer.")
    p.add_argument("--cwd", default=None, help="Workspace root (default: current directory).")
    p.add_argument("--model", default=None)
    p.add_argument("--provider", default=None)
    p.add_argument("--as-of", default=None, help="YYYY-MM-DD point-in-time mode.")
    p.add_argument("--auto-approve", action="store_true", help="Approve edits/shell without asking.")
    args = p.parse_args()

    runtime = AgentRuntime(
        root_run_ctx=RunContext(
            as_of=date.fromisoformat(args.as_of) if args.as_of else None,
            token_budget=DEFAULT_CONFIG.token_budget,
        )
    )
    checkpointer = checkpointer_for(DEFAULT_CONFIG.checkpoint_db_path.parent / "sophie_tui.sqlite")
    sophie = build_sophie(
        model_name=args.model,
        provider=args.provider,
        cwd=Path(args.cwd) if args.cwd else Path.cwd(),
        runtime=runtime,
        checkpointer=checkpointer,
    )
    if args.non_interactive or not sys.stdin.isatty():
        task = args.non_interactive or sys.stdin.read()
        return run_once(sophie, checkpointer, task, args.auto_approve, args.quiet)
    run_tui(sophie, checkpointer, auto_approve=args.auto_approve)
    return 0


if __name__ == "__main__":
    sys.exit(main())
