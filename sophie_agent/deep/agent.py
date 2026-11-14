"""SOPHIE — the deep agent that fronts the terminal app.

Layering:

    SOPHIE (create_deep_agent)          files, shell, todos, memory, skills, the `task` tool
       └── task(subagent_type=...)       one CompiledSubAgent per core profile
             └── core graph              START -> core -> END, a one-node StateGraph that runs
                   └── SophieAgent       the existing core agent (toolkits, as_of clamp,
                                         DataFrameStore) — unchanged

The core is reached only through the graph wrapper, never by giving SOPHIE the data tools
directly, so the core keeps owning point-in-time correctness and the bulk-result store.
"""

from __future__ import annotations

import os
import subprocess
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from deepagents import CompiledSubAgent, create_deep_agent
from deepagents.backends import CompositeBackend, FilesystemBackend, LocalShellBackend
from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.config import get_stream_writer
from langgraph.graph import END, START, MessagesState, StateGraph

from ..core.agent import SophieAgent
from ..core.models import build_chat_model, provider_from_str
from ..core.profiles import get_profile
from ..core.runtime import AgentRuntime

# Core profiles SOPHIE can delegate to: subagent name -> profile key. The core `supervisor` is
# deliberately absent — SOPHIE replaces it.
CORE_SUBAGENTS: dict[str, str] = {
    "sophie-core": "generalist",
    "option-strategist": "option_strategist",
    "quant": "quant",
}

# Tools that pause for approval in "ask" mode.
APPROVAL_TOOLS = ("write_file", "edit_file", "execute")

SOPHIE_HOME = Path(os.environ.get("SOPHIE_HOME", Path.home() / ".sophie"))
HOME_ROUTE = "/~sophie/"

# Local by default: SOPHIE and every core sub-agent run on one Ollama model. Override with
# --model/--provider or these env vars (e.g. SOPHIE_MODEL=deepseek-chat SOPHIE_PROVIDER=DeepSeek).
DEFAULT_MODEL = os.environ.get("SOPHIE_MODEL", "qwen3.5:latest")
DEFAULT_PROVIDER = os.environ.get("SOPHIE_PROVIDER", "Ollama")
# Ollama's context window. Also declared as the model's max_input_tokens so deepagents summarises
# before the window fills — without it, deepagents assumes 170k and Ollama silently truncates.
NUM_CTX = int(os.environ.get("SOPHIE_NUM_CTX", "32768"))
EXECUTE_TIMEOUT = int(os.environ.get("SOPHIE_EXECUTE_TIMEOUT", "300"))
# Thinking models (qwen3.5) left on "think" put the closing summary into hidden reasoning and end
# with an empty message; off by default. SOPHIE_THINK=1 turns it back on.
THINK = os.environ.get("SOPHIE_THINK", "0") == "1"

SYSTEM_PROMPT = """You are SOPHIE, a personal terminal agent for the owner of the Sophie finance platform: a coding agent first, with Sophie's data one delegation away. You run on Windows; the working directory is {cwd}, shown to you as `/`.
{git}
## Coding
- Read before you write: `ls`, `glob`, `grep`, `read_file` to find the relevant code and the project's conventions (AGENTS.md / CLAUDE.md, existing tests, style) before changing anything.
- Change code with `edit_file` (small exact replacements); use `write_file` only for new files. Keep diffs minimal and in the style of the surrounding code. Never leave placeholders or TODO stubs.
- File tool paths are virtual: `/` is the working directory, so `/src/app.py`, never `C:/...`.
- `execute` runs a command in the working directory through Windows cmd.exe. Use it to run tests, linters, scripts and git. For POSIX syntax use `bash -lc "..."`; for PowerShell use `powershell -NoProfile -Command "..."`. Python projects here use `poetry run ...` when a pyproject.toml is present.
- After a change, verify it: run the relevant tests or the script, read the output, fix failures. Say plainly what you ran and what passed or failed; never claim an unverified result.
- Do not commit, push, or delete files unless the user asks.
- For multi-step work, keep a todo list with `write_todos` and update it as you go.

## Sophie data
For the wiki, market data (SQL/GraphQL), live or historical SPX option chains, strategy legs and pricing, or backtest results, delegate with the `task` tool to a core agent. They hold the data tools; you do not. Never invent numbers they did not return.
{subagents}

## Style
Be concise; your output renders as Markdown in a terminal. Long-term memory lives in `{home}AGENTS.md`; edit it when the user asks you to remember something.
{as_of}"""


class _ProgressRelay(BaseCallbackHandler):
    """Forwards a core run's tool calls to the parent stream as `custom` events, so the terminal
    shows what a delegated core agent is doing while it works (the core runs inside one node, so
    its own steps never surface in the parent's `updates` stream)."""

    def __init__(self, agent_name: str, writer) -> None:
        self.agent_name = agent_name
        self.writer = writer

    def on_tool_start(self, serialized, input_str, **kwargs) -> None:
        name = (serialized or {}).get("name") or kwargs.get("name") or "tool"
        self.writer({"subagent": self.agent_name, "tool": name, "args": str(input_str)[:200]})


def _core_graph(agent: SophieAgent, runtime: AgentRuntime):
    """Wrap a core SophieAgent as a one-node graph so deepagents can run it as a subagent.

    Each `task` call gets a child SophieContext (same DataFrameStore, deeper RunContext that shares
    the usage accumulator) and a fresh core thread, so subagent runs never share history.
    """

    def core(state: MessagesState) -> dict:
        task = next(
            (m.content for m in reversed(state["messages"]) if isinstance(m, HumanMessage)), ""
        )
        out = agent.invoke(
            task if isinstance(task, str) else str(task),
            context=runtime.root_context().child(),
            thread_id=f"sophie-task-{uuid.uuid4().hex[:8]}",
            callbacks=[_ProgressRelay(agent.name, get_stream_writer())],
        )
        return {"messages": [AIMessage(content=out["output"] or "(no answer)")]}

    g = StateGraph(MessagesState)
    g.add_node("core", core)
    g.add_edge(START, "core")
    g.add_edge("core", END)
    return g.compile(name=agent.name)


def _build_model(model_name: str, provider: str):
    prov = provider_from_str(provider)
    if prov.value != "Ollama":
        return build_chat_model(model_name, prov)
    llm = build_chat_model(model_name, prov, num_ctx=NUM_CTX, reasoning=THINK)
    llm.profile = {**(llm.profile or {}), "max_input_tokens": NUM_CTX}
    return llm


def _git_summary(cwd: Path) -> str:
    """Branch + short status, so the agent knows it is in a repo (as dcode shows at startup)."""
    try:
        out = subprocess.run(
            ["git", "status", "-sb", "--untracked-files=no"],
            cwd=cwd, capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    if out.returncode != 0:
        return ""
    lines = out.stdout.strip().splitlines()
    more = f"\n  … {len(lines) - 16} more" if len(lines) > 16 else ""
    return "Git (at session start):\n  " + "\n  ".join(lines[:16]) + more + "\n"


@dataclass
class Sophie:
    """Everything the UI needs: the compiled deep agent plus what it was built from."""

    graph: object
    runtime: AgentRuntime
    model_name: str
    provider: str
    cwd: Path
    as_of: str | None
    subagents: dict[str, str] = field(default_factory=dict)


def build_sophie(
    *,
    model_name: str | None = None,
    provider: str | None = None,
    cwd: Path | None = None,
    runtime: AgentRuntime | None = None,
    checkpointer=None,
) -> Sophie:
    runtime = runtime or AgentRuntime()
    model_name = model_name or DEFAULT_MODEL
    provider = provider or DEFAULT_PROVIDER
    cwd = (cwd or Path.cwd()).resolve()
    as_of = runtime.root_run_ctx.as_of_iso() if runtime.root_run_ctx.as_of else None

    SOPHIE_HOME.mkdir(parents=True, exist_ok=True)
    (SOPHIE_HOME / "skills").mkdir(exist_ok=True)
    memory_file = SOPHIE_HOME / "AGENTS.md"
    if not memory_file.exists():
        memory_file.write_text("# SOPHIE memory\n\n", encoding="utf-8")

    llm = _build_model(model_name, provider)

    subagents = []
    lines = []
    for name, key in CORE_SUBAGENTS.items():
        profile = get_profile(key)
        # Built here rather than via runtime.build_agent so the core shares SOPHIE's model object:
        # one Ollama model, one num_ctx — a differing num_ctx makes Ollama reload the weights on
        # every hand-off between SOPHIE and the core.
        core = SophieAgent(
            default_context=runtime.root_context(),
            toolkits=runtime.build_toolkits(profile),
            model_name=model_name,
            provider=provider,
            config=runtime.config,
            system_prompt=profile.system_prompt,
            answer_model=profile.answer_model,
            name=profile.key,
            max_iterations=profile.max_iterations,
            llm=llm,
        )
        subagents.append(
            CompiledSubAgent(
                name=name, description=profile.description, runnable=_core_graph(core, runtime)
            )
        )
        lines.append(f"  - `{name}`: {profile.description}")

    # Point-in-time mode drops the shell: `execute` could read the raw parquet chains and see past
    # as_of, which is exactly what the core's clamp exists to prevent.
    workspace = (
        FilesystemBackend(root_dir=cwd, virtual_mode=True)
        if as_of
        else LocalShellBackend(
            root_dir=cwd, virtual_mode=True, inherit_env=True, timeout=EXECUTE_TIMEOUT
        )
    )
    backend = CompositeBackend(
        default=workspace,
        routes={HOME_ROUTE: FilesystemBackend(root_dir=SOPHIE_HOME, virtual_mode=True)},
    )

    prompt = SYSTEM_PROMPT.format(
        cwd=cwd,
        home=HOME_ROUTE,
        subagents="\n".join(lines),
        git=_git_summary(cwd),
        as_of=(
            f"\nPOINT-IN-TIME MODE: as_of={as_of}. Core agents enforce it; the shell is disabled. "
            "Do not read raw data files to answer market questions."
            if as_of
            else ""
        ),
    )

    graph = create_deep_agent(
        model=llm,
        system_prompt=prompt,
        subagents=subagents,
        backend=backend,
        memory=[f"{HOME_ROUTE}AGENTS.md"]
        + [f"/{f}" for f in ("AGENTS.md", "CLAUDE.md") if (cwd / f).is_file()],
        # Shared with agy via the repo's .agents/skills/; only pass sources that exist (a missing
        # one logs an error on every turn).
        skills=[f"{HOME_ROUTE}skills/"]
        + [f"/{d}/" for d in (".agents/skills", ".claude/skills") if (cwd / d).is_dir()],
        interrupt_on={t: True for t in APPROVAL_TOOLS},
        checkpointer=checkpointer,
        name="sophie",
    )
    return Sophie(
        graph=graph,
        runtime=runtime,
        model_name=model_name,
        provider=provider,
        cwd=cwd,
        as_of=as_of,
        subagents=dict(CORE_SUBAGENTS),
    )
