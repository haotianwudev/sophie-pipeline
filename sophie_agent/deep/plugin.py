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

Registered as the `sophie` entry point in the `sophie_code.plugins` group (pyproject.toml), so it
loads whenever sophie-code runs inside this repo's environment: see `sophie-data.cmd`.
"""

from __future__ import annotations

import uuid
from datetime import date

from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.messages import AIMessage, HumanMessage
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


def load(ctx: PluginContext) -> Plugin:
    from deepagents import CompiledSubAgent

    runtime = _runtime(ctx.as_of)
    subagents, lines = [], []
    for name, key in CORE_SUBAGENTS.items():
        profile = get_profile(key)
        # The core shares SOPHIE's model object: one local model, one context size. A second model
        # with a different context makes a local server reload weights on every hand-off.
        core = SophieAgent(
            default_context=runtime.root_context(),
            toolkits=runtime.build_toolkits(profile),
            model_name=ctx.settings.model,
            config=runtime.config,
            system_prompt=profile.system_prompt,
            answer_model=profile.answer_model,
            name=profile.key,
            max_iterations=profile.max_iterations,
            llm=ctx.llm,
        )
        subagents.append(CompiledSubAgent(name=name, description=profile.description, runnable=_core_graph(core, runtime)))
        lines.append(f"- `{name}`: {profile.description}")

    return Plugin(
        name="sophie-data",
        subagents=subagents,
        prompt=PROMPT.format(subagents="\n".join(lines)),
        # In point-in-time mode the shell could read raw parquet chains past as_of, which is what
        # the core's clamp exists to prevent.
        disable_shell=bool(ctx.as_of),
        usage=lambda: runtime.root_run_ctx.usage.as_dict(),
        banner=f"sophie-data  {', '.join(CORE_SUBAGENTS)}",
    )
