"""The Sophie data plugin for SOPHIE (sophie-code).

sophie-code is the terminal coding agent; this plugin gives it the core Sophie agent's profiles as
subagents, reached through its `task` tool:

    SOPHIE (sophie-code, create_deep_agent)
       └── task(subagent_type="quant", ...)     one CompiledSubAgent per core profile
             └── core graph                     START -> core -> END, one node
                   └── SophieAgent              the core agent, unchanged: toolkits, as_of clamp,
                                                DataFrameStore

The core is reached only through that one-node graph, never by giving SOPHIE the data tools, so the
core keeps owning point-in-time correctness and the bulk-result store, and SOPHIE's context pays one
line per subagent instead of ~35 tool schemas.

It also gives SOPHIE two tools of her own for the local SPX chain archive her `spx_chain` dataset reads
(data/spx_chain_unified): `spx_chain_status` (read-only) and `spx_chain_sync` (asks first), both over
src/tools/spx_chain_sync.py.

Registered as the `sophie` entry point in the `sophie_code.plugins` group (pyproject.toml), so it
loads whenever sophie-code runs inside this repo's environment: see `sophie-data.cmd`.
"""

from __future__ import annotations

import uuid
from datetime import date

from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.messages import AIMessage, HumanMessage
from langchain_core.tools import tool
from langgraph.config import get_stream_writer
from langgraph.graph import END, START, MessagesState, StateGraph
from sophie_code import Plugin, PluginContext

from ..core.agent import SophieAgent
from ..core.config import DEFAULT_CONFIG
from ..core.profiles import get_profile
from ..core.runtime import AgentRuntime
from ..context.runcontext import RunContext

# Core profiles SOPHIE can delegate to: subagent name -> profile key. The core `supervisor` is
# deliberately absent: SOPHIE replaces it.
CORE_SUBAGENTS: dict[str, str] = {
    "sophie-core": "generalist",
    "option-strategist": "option_strategist",
    "quant": "quant",
}

PROMPT = """## Sophie data
For the Sophie wiki, market data (SQL/GraphQL), live or historical SPX option chains, strategy legs and pricing, or backtest results, delegate with the `task` tool to a core agent. They hold the data tools; you do not. Never invent numbers they did not return.
{subagents}"""

CHAIN_PROMPT = """## SPX chain archive
The `spx_chain` dataset is the local unified archive (2010 to the last sync); the live capture lands in GCS each session around 17:05 ET. Before a backtest that needs recent days, call `spx_chain_status`; when the local archive is behind the bucket, call `spx_chain_sync`."""

# what to tell the model after each outcome (every tool reply says what comes next)
_NEXT_OK = "Next: the spx_chain dataset now reads these days; rerun a backtest with force=True if it used older data."
_NEXT_AUTH = "Next: open_terminal('gcloud auth login'), ask the user to sign in and say when done, then sync again."
_NEXT_GAPS = ("Next: capture gaps are sessions the ETL never recorded; tell the user. They can be backfilled from "
              "ThetaData (sophie-pipeline's spx-option-backfill skill). Quarantined days need a person to look.")


def _chain_next(s: dict) -> str:
    if not s.get("auth_ok", True):
        return _NEXT_AUTH
    if s.get("error"):
        return "Next: report the error to the user."
    return _NEXT_GAPS if (s.get("capture_gaps") or s.get("quarantined")) else _NEXT_OK


def chain_tools() -> list:
    from src.tools.spx_chain_sync import format_status, last_status, sync_live_chain

    @tool
    def spx_chain_status() -> str:
        """How current the local SPX option chain archive (the spx_chain dataset) is: the last sync, the newest
        day in GCS vs locally, capture gaps. Read-only; does not contact GCS."""
        s = last_status()
        return format_status(s) + "\nNext: call spx_chain_sync to bring it up to date."

    @tool
    def spx_chain_sync(dry_run: bool = False) -> str:
        """Pull new SPX option chain days from the live GCS capture into the local unified archive (the spx_chain
        dataset): only new or changed days, MD5-verified, validated, published atomically. Safe to repeat.
        dry_run=True lists what would change and writes nothing. Takes about 30 s."""
        s = sync_live_chain(dry_run=dry_run)
        return f"{format_status(s)}\n{_chain_next(s)}"

    return [spx_chain_status, spx_chain_sync]


# One runtime per as_of date for the life of the process, so a /model switch keeps the
# DataFrameStore and the usage counters.
_RUNTIMES: dict[str | None, AgentRuntime] = {}


class _ProgressRelay(BaseCallbackHandler):
    """Forwards a core run's tool calls to the parent stream as `custom` events, so the terminal
    shows what a delegated core agent is doing (its steps never reach the parent's `updates`)."""

    def __init__(self, agent_name: str, writer) -> None:
        self.agent_name = agent_name
        self.writer = writer

    def on_tool_start(self, serialized, input_str, **kwargs) -> None:
        name = (serialized or {}).get("name") or kwargs.get("name") or "tool"
        self.writer({"subagent": self.agent_name, "tool": name, "args": str(input_str)[:200]})


def _core_graph(agent: SophieAgent, runtime: AgentRuntime):
    """Each `task` call gets a child SophieContext (same DataFrameStore, deeper RunContext sharing
    the usage accumulator) and a fresh core thread, so subagent runs never share history."""

    def core(state: MessagesState) -> dict:
        task = next((m.content for m in reversed(state["messages"]) if isinstance(m, HumanMessage)), "")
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


def _runtime(as_of: str | None) -> AgentRuntime:
    if as_of not in _RUNTIMES:
        _RUNTIMES[as_of] = AgentRuntime(
            root_run_ctx=RunContext(
                as_of=date.fromisoformat(as_of) if as_of else None,
                token_budget=DEFAULT_CONFIG.token_budget,
            )
        )
    return _RUNTIMES[as_of]


def core_agent(name: str, llm, model_name: str, as_of: str | None = None) -> SophieAgent:
    """One core Sophie agent (`sophie-core`, `option-strategist`, `quant`) on SOPHIE's model object: one local
    model, one context size (a second model with a different context makes a local server reload weights on every
    hand-off). Shared by the subagents below and the one-shot `python -m sophie_agent.ask`."""
    if name not in CORE_SUBAGENTS:
        raise ValueError(f"no core agent {name!r}; agents: {', '.join(CORE_SUBAGENTS)}")
    runtime = _runtime(as_of)
    profile = get_profile(CORE_SUBAGENTS[name])
    return SophieAgent(
        default_context=runtime.root_context(),
        toolkits=runtime.build_toolkits(profile),
        model_name=model_name,
        config=runtime.config,
        system_prompt=profile.system_prompt,
        answer_model=profile.answer_model,
        name=profile.key,
        max_iterations=profile.max_iterations,
        llm=llm,
    )


def load(ctx: PluginContext) -> Plugin:
    from deepagents import CompiledSubAgent

    runtime = _runtime(ctx.as_of)
    subagents, lines = [], []
    for name, key in CORE_SUBAGENTS.items():
        profile = get_profile(key)
        core = core_agent(name, ctx.llm, ctx.settings.model, ctx.as_of)
        subagents.append(CompiledSubAgent(name=name, description=profile.description, runnable=_core_graph(core, runtime)))
        lines.append(f"- `{name}`: {profile.description}")

    return Plugin(
        name="sophie-data",
        subagents=subagents,
        # point-in-time mode gets no archive tools: the archive holds days past as_of
        tools=[] if ctx.as_of else chain_tools(),
        ask_before=[] if ctx.as_of else ["spx_chain_sync"],
        prompt=PROMPT.format(subagents="\n".join(lines)) + ("" if ctx.as_of else "\n\n" + CHAIN_PROMPT),
        # In point-in-time mode the shell could read raw parquet chains past as_of, which is what
        # the core's clamp exists to prevent.
        disable_shell=bool(ctx.as_of),
        usage=lambda: runtime.root_run_ctx.usage.as_dict(),
        banner=f"sophie-data  {', '.join(CORE_SUBAGENTS)}",
    )
