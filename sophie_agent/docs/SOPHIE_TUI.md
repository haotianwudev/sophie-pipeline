# SOPHIE — high-level design

SOPHIE is a personal terminal agent: a coding agent first, with the Sophie platform's data one
delegation away. Its look and behaviour are modelled on LangChain's Deep Agents Code (`dcode`). It is
built on the `deepagents` SDK and sits **on top of** the existing core agent
([SOPHIE_AGENT.md](SOPHIE_AGENT.md)), which it reuses unchanged.

```
sophie                      # in any directory: that directory becomes the workspace
sophie -n "fix the failing test in tests/test_x.py" --auto-approve
sophie --as-of 2023-06-30   # point-in-time research, shell disabled
```

## Goals and non-goals

| Goals | Non-goals |
|---|---|
| Code in any local repo: read, edit, run tests, iterate | Replace the core agent or its toolkits |
| Reach Sophie data (wiki, SQL/GraphQL, SPX chains, strategies) without leaving the terminal | A web UI (the AG-UI chat widget stays the web surface) |
| Run fully local on Ollama by default | Sandboxed execution (the shell runs on the host, behind approvals) |
| Approvals before anything changes the machine | Feature parity with `dcode` (only the minimum UX is copied) |
| Resumable threads and long-term memory | |

## Architecture

```
┌─ TERMINAL ───────────────────────────────────────────────────────────────────┐
│  deep/tui.py   SophieApp (Textual)        sophie.py   CLI + one-shot (-n)     │
│  banner · transcript · tool rows · approval panel · todo panel · status bar  │
└───────────────┬──────────────────────────────────────────────────────────────┘
                │ graph.stream(updates | messages | custom, subgraphs=True)
                │ Command(resume=decisions) after an approval
┌─ SOPHIE ──────┴─ deep/agent.py · create_deep_agent ──────────────────────────┐
│  model ........ one shared chat model (default Ollama qwen3.5, num_ctx 32k)  │
│  middleware ... filesystem · todos · summarisation · memory · skills ·       │
│                 human-in-the-loop (write_file, edit_file, execute)           │
│  backend ...... CompositeBackend                                             │
│                   /          -> LocalShellBackend(cwd)  (files + cmd.exe)     │
│                   /~sophie/  -> FilesystemBackend(~/.sophie)  memory, skills │
│  task tool .... subagents ↓                                                  │
└───────────────┬──────────────────────────────────────────────────────────────┘
                │ task(subagent_type="option-strategist", description=...)
┌─ GRAPH BRIDGE ┴─ CompiledSubAgent per core profile ──────────────────────────┐
│  StateGraph(MessagesState):  START -> core -> END                            │
│  core node: SophieAgent.invoke(task, child SophieContext, fresh thread,      │
│             callbacks=[_ProgressRelay])  -> AIMessage(answer)                │
│  sophie-core = generalist · option-strategist · quant                        │
└───────────────┬──────────────────────────────────────────────────────────────┘
                │
┌─ CORE (unchanged) ───────────────────────────────────────────────────────────┐
│  SophieAgent (create_agent) · toolkits: wiki, options, strategy, market,     │
│  dataframe · RunContext(as_of clamp) · DataFrameStore · sqlite checkpointer  │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Why a graph bridge rather than giving SOPHIE the data tools

- **The core keeps its guarantees.** The `as_of` clamp, the DataFrameStore (bulk results never enter
  model context), and each profile's prompt live in the core; SOPHIE only sees the final answer.
- **SOPHIE's context stays small.** About 35 data tools would crowd a 32k local context
  alongside the coding tools. Behind `task`, they cost one tool schema plus a line per subagent.
- **No edits to the core.** The only core change is an optional `callbacks=` argument on
  `SophieAgent.invoke`, used to stream progress.

A one-node `StateGraph` is the adapter because `CompiledSubAgent` needs a runnable whose state has
`messages`. The core agent also needs a per-call `SophieContext`, and LangGraph does not pass that
through a subagent call, so the node supplies it explicitly.

## A turn, end to end

1. **Input.** The prompt widget sends text to SophieApp. `/commands` and `!shell` are handled
   locally and never reach the model. `@path` tokens attach the file's contents to the message.
2. **Run.** A worker thread calls `graph.stream(...)` on the thread's checkpoint. It runs in a
   thread because `SqliteSaver` is sync-only, so the UI loop must not block. Every UI change goes
   back through `call_from_thread`.
3. **Stream.**
   - `messages` events from the top-level `model` node stream assistant text into a Markdown widget.
   - `updates` events add tool-call rows, fill in results, and refresh the todo panel.
   - `custom` events are `_ProgressRelay` reporting core tool calls (`⎿ quant · sql_query`), shown
     indented. `Ctrl+T` hides them.
4. **Approval.** For `write_file`, `edit_file` or `execute`, the HITL middleware interrupts. The UI
   shows a diff, a file preview, or the command.
   - `y` sends `Command(resume={"decisions": [approve…]})`, and `n` sends a reject decision.
   - `a` approves and switches to auto mode. `Shift+Tab` toggles ask/auto at any time.
   - Each message is drawn once, so the AIMessage replayed on resume doesn't draw twice.
5. **Delegation.** `task` invokes the bridge graph. The core runs its own tool loop, and only its
   answer comes back as the tool result.
6. **Interrupt.** `Esc` sets a flag that the stream loop checks between events. deepagents' tool-call
   patching repairs any dangling call on the next turn.

## State and persistence

| What | Where | Lifetime |
|---|---|---|
| SOPHIE threads (messages, todos, files state) | `<checkpoint dir>/sophie_tui.sqlite`, thread `sophie-YYYYMMDD-HHMM-xxxx` | Permanent. `/threads` lists them and `/threads <n>` resumes one. |
| Core sub-runs | the core's own sqlite checkpointer, thread `<profile>:sophie-task-xxxx` | One per `task` call, never reused |
| Long-term memory | `~/.sophie/AGENTS.md` (plus the workspace's `AGENTS.md` / `CLAUDE.md` when present) | Loaded every turn; agent edits it; `/remember <text>` appends |
| Skills | `~/.sophie/skills/` + workspace `.agents/skills/`, `.claude/skills/` | Progressive disclosure: names in prompt, body on demand |
| Bulk data results | core `DataFrameStore`, shared across all `task` calls in a session | Process lifetime |

## Models

- **Default: everything on local Ollama `qwen3.5:latest`.** SOPHIE and all core subagents share
  **one model object**. If the core built its own model with a different `num_ctx`, Ollama would
  reload the weights on every hand-off.
- **`num_ctx` = 32768** (`SOPHIE_NUM_CTX`). The same number is set as the model's
  `profile.max_input_tokens`, so deepagents summarizes at 85% of the real window. Without it,
  deepagents assumes 170k tokens and Ollama truncates the start of the conversation without any
  error.
- **Thinking off** (`SOPHIE_THINK=0`). With thinking on, qwen3.5 puts its closing summary into
  hidden reasoning and ends on an empty message. Observed: turning thinking off fixed the empty
  final answer.
- **Overrides:** `--model/--provider`, `SOPHIE_MODEL`/`SOPHIE_PROVIDER`, or `/model <name> [provider]`
  mid-session (e.g. `/model deepseek-chat DeepSeek`). The core profiles' own model settings are
  bypassed while running under SOPHIE.

## Safety model

| Risk | Control |
|---|---|
| Agent edits or deletes files | `write_file`/`edit_file` require approval in ask mode, and the virtual filesystem keeps file tools inside the workspace (`..`, `~`, absolute paths blocked) |
| Agent runs a harmful command | `execute` requires approval in ask mode. It is **not sandboxed** and runs `cmd.exe` on the host with your environment. Auto mode is your explicit choice. |
| Non-interactive runs | `-n` rejects every gated call unless `--auto-approve` is passed |
| Look-ahead bias in research | `--as-of` swaps the shell backend for a plain filesystem backend, because `execute` could read raw parquet chains past `as_of`. Data questions go through the core, which enforces the clamp. |
| Memory used as injected instructions | deepagents frames memory as reference data, not system instructions; no credentials are written to memory |

## UX map (vs `dcode`)

| `dcode` | SOPHIE |
|---|---|
| Banner, transcript, tool rows that open and close | Same. `Ctrl+O` opens or closes the last tool output. |
| Diff approvals, `Shift+Tab` approval modes | Same, with two modes: ask / auto |
| Subagent panel (`Ctrl+T`) | Indented core steps, toggled with `Ctrl+T` |
| `!` shell, `@file` mentions | Same |
| `/threads`, `/clear`, `/model`, `/remember`, `/tokens`, `/agents`, `/help`, `/quit` | Same names |
| `-n`, `-q`, piped stdin | Same |
| `/offload`, `/goal`, `/rubric`, MCP, sandboxes, themes, `@@thread` refs | Not built (see below) |

## Extension points

- **Another core specialist:** add an `AgentProfile` in `core/profiles.py`, then add a line to
  `CORE_SUBAGENTS` in `deep/agent.py`.
- **A local coding helper subagent:** pass a declarative `SubAgent` dict alongside the compiled ones.
- **More gated tools:** add them to `APPROVAL_TOOLS`.
- **A slash command:** add a branch in `SophieApp._command` and a line in `HELP`.
- **MCP tools:** load them with `langchain-mcp-adapters` and pass them as `tools=` to
  `create_deep_agent`.

## Known limits

- deepagents is pinned to **0.7.30**. Newer versions need `certifi>=2026.10`, which
  `polygon-api-client` blocks.
- Single-line prompt input (no `Shift+Enter` newline yet). Paste multi-line text or use `@file`.
- The Windows shell is `cmd.exe`. The prompt tells the model to wrap POSIX or PowerShell syntax
  in `bash -lc` or `powershell -Command`.
- Small local models follow the todo and subagent conventions loosely. qwen3.5 sometimes writes a
  `todos.txt` instead of calling `write_todos`. Larger or remote models do better.
- There is no automated test suite for `deep/` yet. Verification so far: headless Textual pilot runs
  with screenshots, plus one-shot runs for coding (write test, fix bug, rerun), delegation and
  approval rejection.

## Files

| File | Role |
|---|---|
| `sophie_agent/deep/agent.py` | `build_sophie()`: model, backend, memory, skills, HITL, graph bridge, prompt |
| `sophie_agent/deep/tui.py` | `SophieApp`, the Textual UI, worker thread and approval flow |
| `sophie_agent/sophie.py` | CLI entry point, one-shot mode, checkpointer wiring |
| `sophie.cmd` (repo root) | Windows launcher. A copy in `~/.local/bin` puts `sophie` on PATH. |
| `sophie_agent/core/agent.py` | Core. Only change: optional `callbacks=` on `invoke` |
