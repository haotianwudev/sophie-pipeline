"""SOPHIE terminal UI — a minimal Textual app modelled on Deep Agents Code (`dcode`).

Layout: banner, scrolling transcript, todo panel, prompt, status bar.
Keys:   Enter send · Esc interrupt · Shift+Tab approval mode (ask/auto) · Ctrl+O expand last tool
        output · Ctrl+T toggle sub-agent steps · Ctrl+D / Ctrl+C quit.
        While an approval is pending: y approve · n reject · a approve and switch to auto.
Input:  `/command`, `!shell command`, `@path` injects that file's contents.

The graph runs in a worker thread (the sqlite checkpointer is sync-only); every UI change goes
back through `call_from_thread`.
"""

from __future__ import annotations

import json
import re
import sqlite3
import subprocess
import time
import uuid
from datetime import datetime
from pathlib import Path

from langchain_core.messages import AIMessage, AIMessageChunk, HumanMessage, ToolMessage
from langgraph.types import Command
from rich.markup import escape
from rich.syntax import Syntax
from rich.text import Text
from textual import work
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import VerticalScroll
from textual.widgets import Collapsible, Input, Markdown, Static

from .agent import SOPHIE_HOME, Sophie, build_sophie

LOGO = r"""
 ███████  ██████  ██████  ██   ██ ██ ███████
 ██      ██    ██ ██   ██ ██   ██ ██ ██
 ███████ ██    ██ ██████  ███████ ██ █████
      ██ ██    ██ ██      ██   ██ ██ ██
 ███████  ██████  ██      ██   ██ ██ ███████"""

HELP = """\
**Commands**
- `/help` this list · `/clear` new thread · `/threads` recent threads · `/threads <n>` resume one
- `/model <name> [provider]` switch model · `/agents` core sub-agents · `/tokens` usage
- `/remember <text>` append to `~/.sophie/AGENTS.md` · `/mode` toggle approvals · `/quit`
- `!<cmd>` run a shell command yourself · `@path` attach a file

**Keys** Esc interrupt · Shift+Tab approval mode · Ctrl+O expand tool output · Ctrl+T sub-agent steps · Ctrl+D quit"""

MENTION = re.compile(r"@([\w./\\:-]+)")
TODO_MARK = {"completed": "[green]✔[/]", "in_progress": "[yellow]◐[/]", "pending": "[dim]○[/]"}


def _text(msg) -> str:
    t = getattr(msg, "text", None)  # a str property in langchain-core 1.x (calling it is deprecated)
    return str(t) if t is not None else str(msg.content)


def _short_args(args: dict, limit: int = 90) -> str:
    if not args:
        return ""
    if len(args) == 1:
        s = str(next(iter(args.values())))
    else:
        s = ", ".join(f"{k}={v!r}" for k, v in args.items())
    s = s.replace("\n", " ")
    return s if len(s) <= limit else s[: limit - 1] + "…"


def checkpointer_for(sophie_db: Path):
    from langgraph.checkpoint.sqlite import SqliteSaver

    sophie_db.parent.mkdir(parents=True, exist_ok=True)
    saver = SqliteSaver(sqlite3.connect(str(sophie_db), check_same_thread=False))
    saver.setup()
    return saver


def new_thread_id() -> str:
    return f"sophie-{datetime.now():%Y%m%d-%H%M}-{uuid.uuid4().hex[:4]}"


class ToolCall(Collapsible):
    """One tool call: a one-line header, the result folded underneath."""

    def __init__(self, name: str, args: dict) -> None:
        self.tool_name = name
        self.body = Static("[dim]running…[/]")
        super().__init__(self.body, title=f"● {name}({_short_args(args)})", collapsed=True)

    def set_result(self, content: str, error: bool = False) -> None:
        first = content.strip().splitlines()[0] if content.strip() else "(empty)"
        mark = "✗" if error else "⎿"
        self.title = f"{self.title.split('  ⎿')[0].split('  ✗')[0]}  {mark} {first[:70]}"
        self.body.update(Text(content[:20000]))


class SophieApp(App):
    TITLE = "SOPHIE"
    CSS = """
    Screen { background: $surface; }
    #log { height: 1fr; padding: 0 1; scrollbar-size-vertical: 1; }
    #banner { color: $accent; padding: 0 1; }
    .user { margin: 1 0 0 0; color: $text; background: $boost; padding: 0 1; }
    .assistant { margin: 0 0 0 0; padding: 0 0; }
    .info { color: $text-muted; }
    .error { color: $error; }
    .sub { color: $text-muted; padding-left: 4; }
    .approval { border: round $warning; padding: 0 1; margin: 1 0; }
    Collapsible { border: none; padding: 0; margin: 0; background: transparent; }
    Collapsible > Contents { padding: 0 0 0 4; }
    #todos { display: none; border: round $primary; padding: 0 1; margin: 0 1; max-height: 12; }
    #prompt { margin: 0 1; border: round $accent; }
    #status { height: 1; padding: 0 1; color: $text-muted; background: $panel; }
    """
    BINDINGS = [
        Binding("escape", "interrupt", "Interrupt", priority=True),
        Binding("shift+tab", "cycle_mode", "Approval mode", priority=True),
        Binding("ctrl+o", "toggle_output", "Tool output", priority=True),
        Binding("ctrl+t", "toggle_sub", "Sub-agent steps", priority=True),
        Binding("ctrl+d", "quit", "Quit", priority=True),
        Binding("ctrl+c", "quit", "Quit", priority=True),
        Binding("y", "decide('approve')", show=False),
        Binding("n", "decide('reject')", show=False),
        Binding("a", "decide('auto')", show=False),
    ]

    def __init__(self, sophie: Sophie, checkpointer, auto_approve: bool = False) -> None:
        super().__init__()
        self.sophie = sophie
        self.checkpointer = checkpointer
        self.thread_id = new_thread_id()
        self.mode = "auto" if auto_approve else "ask"
        self.running = False
        self.cancel = False
        self.pending: dict | None = None
        self.approval_widget: Static | None = None
        self.tokens = 0
        self.show_sub = True
        self.started = 0.0
        self.tool_widgets: dict[str, ToolCall] = {}
        self.seen_ids: set[str] = set()
        self.stream_widget: Markdown | None = None
        self.stream_buf = ""
        self.stream_flush = 0.0

    # ------------------------------------------------------------------ layout

    def compose(self) -> ComposeResult:
        with VerticalScroll(id="log"):
            yield Static(self._banner(), id="banner")
        yield Static(id="todos")
        yield Input(placeholder="Ask SOPHIE…  (/help for commands)", id="prompt")
        yield Static(id="status")

    def on_mount(self) -> None:
        self.query_one("#prompt", Input).focus()
        self.set_interval(1, self._status)
        self._status()

    def _banner(self) -> str:
        s = self.sophie
        lines = [
            f"[bold]{LOGO}[/]",
            "",
            f"  [b]cwd[/]    {escape(str(s.cwd))}",
            f"  [b]model[/]  {s.provider}/{s.model_name}",
            f"  [b]core[/]   {', '.join(s.subagents)}",
        ]
        if s.as_of:
            lines.append(f"  [b yellow]as_of  {s.as_of}  (point-in-time, shell off)[/]")
        lines.append("\n  [dim]/help for commands · Shift+Tab approval mode · Esc interrupt[/]")
        return "\n".join(lines)

    def _status(self) -> None:
        mode = "[green]auto-approve[/]" if self.mode == "auto" else "[yellow]ask before edits/shell[/]"
        state = f"[cyan]working {time.time() - self.started:.0f}s[/]" if self.running else "ready"
        self.query_one("#status", Static).update(
            f"{state}  ·  {mode}  ·  {self.sophie.model_name}  ·  {self.thread_id}  ·  {self.tokens:,} tok"
        )

    def _mount(self, widget) -> None:
        log = self.query_one("#log", VerticalScroll)
        log.mount(widget)
        log.scroll_end(animate=False)

    def _info(self, text: str, cls: str = "info") -> None:
        self._mount(Static(text, classes=cls))

    # ------------------------------------------------------------------ input

    def on_input_submitted(self, event: Input.Submitted) -> None:
        text = event.value.strip()
        event.input.value = ""
        if not text:
            return
        if self.pending is not None:
            self._info("Answer the approval first: y / n / a", "error")
            return
        if text.startswith("/"):
            self._command(text)
        elif text.startswith("!"):
            self._shell(text[1:].strip())
        elif self.running:
            self._info("Still working — Esc to interrupt.", "error")
        else:
            self._mount(Static(Text(f"> {text}"), classes="user"))
            self._run({"messages": [HumanMessage(content=self._expand_mentions(text))]})

    def _expand_mentions(self, text: str) -> str:
        attached = []
        for m in MENTION.finditer(text):
            p = (self.sophie.cwd / m.group(1)).resolve()
            if p.is_file() and p.stat().st_size < 200_000:
                attached.append(f'<file path="{m.group(1)}">\n{p.read_text(encoding="utf-8", errors="replace")}\n</file>')
                self._info(f"  attached {m.group(1)}")
        return text + ("\n\n" + "\n\n".join(attached) if attached else "")

    def _shell(self, cmd: str) -> None:
        self._mount(Static(Text(f"! {cmd}"), classes="user"))
        try:
            r = subprocess.run(cmd, shell=True, cwd=self.sophie.cwd, capture_output=True, text=True, timeout=120)
            out = (r.stdout + r.stderr).strip() or f"(exit {r.returncode})"
        except subprocess.TimeoutExpired:
            out = "(timed out after 120s)"
        self._mount(Static(Text(out[:20000]), classes="info"))

    def _command(self, line: str) -> None:
        cmd, _, arg = line.partition(" ")
        arg = arg.strip()
        if cmd in ("/quit", "/exit"):
            self.exit()
        elif cmd == "/help":
            self._mount(Markdown(HELP))
        elif cmd == "/clear":
            self.thread_id = new_thread_id()
            self.tokens = 0
            self.query_one("#log", VerticalScroll).remove_children()
            self._mount(Static(self._banner(), id="banner"))
            self._todos([])
        elif cmd == "/threads":
            self._threads(arg)
        elif cmd == "/model":
            if not arg:
                self._info(f"model: {self.sophie.provider}/{self.sophie.model_name}")
                return
            name, _, provider = arg.partition(" ")
            try:
                self.sophie = build_sophie(
                    model_name=name,
                    provider=provider.strip() or self.sophie.provider,
                    cwd=self.sophie.cwd,
                    runtime=self.sophie.runtime,
                    checkpointer=self.checkpointer,
                )
                self._info(f"model → {self.sophie.provider}/{self.sophie.model_name}")
            except Exception as exc:  # noqa: BLE001 - show any build failure to the user
                self._info(f"could not switch model: {exc}", "error")
        elif cmd == "/agents":
            self._mount(Markdown("\n".join(f"- `{n}` → core profile `{k}`" for n, k in self.sophie.subagents.items())))
        elif cmd == "/tokens":
            core = self.sophie.runtime.root_run_ctx.usage.as_dict()
            self._info(f"SOPHIE: {self.tokens:,} tokens this thread · core agents: {core}")
        elif cmd == "/remember":
            if arg:
                with open(SOPHIE_HOME / "AGENTS.md", "a", encoding="utf-8") as f:
                    f.write(f"- {arg}\n")
                self._info(f"remembered → {SOPHIE_HOME / 'AGENTS.md'}")
            else:
                self._run({"messages": [HumanMessage(content="Save what you learned in this conversation that will matter in future sessions to your memory file.")]})
        elif cmd == "/mode":
            self.action_cycle_mode()
        else:
            self._info(f"unknown command {cmd} — /help", "error")

    def _threads(self, arg: str) -> None:
        conn = self.checkpointer.conn
        rows = conn.execute(
            "SELECT thread_id, MAX(checkpoint_id) c FROM checkpoints WHERE checkpoint_ns='' "
            "GROUP BY thread_id ORDER BY c DESC LIMIT 15"
        ).fetchall()
        if arg:
            try:
                tid = rows[int(arg) - 1][0] if arg.isdigit() else arg
            except IndexError:
                self._info("no such thread", "error")
                return
            self._resume(tid)
            return
        lines = []
        for i, (tid, _) in enumerate(rows, 1):
            msgs = self._history(tid)
            first = next((_text(m) for m in msgs if isinstance(m, HumanMessage)), "")
            lines.append(f"{i:>2}. `{tid}` — {first[:70].replace(chr(10), ' ')} ({len(msgs)} msgs)")
        self._mount(Markdown("\n".join(lines) or "_no threads yet_"))
        self._info("  /threads <n> to resume")

    def _history(self, tid: str) -> list:
        state = self.sophie.graph.get_state({"configurable": {"thread_id": tid}})
        return list(state.values.get("messages", []))

    def _resume(self, tid: str) -> None:
        self.thread_id = tid
        self.query_one("#log", VerticalScroll).remove_children()
        self._mount(Static(self._banner(), id="banner"))
        for m in self._history(tid):
            if isinstance(m, HumanMessage):
                self._mount(Static(Text(f"> {_text(m)[:2000]}"), classes="user"))
            elif isinstance(m, AIMessage):
                if _text(m).strip():
                    self._mount(Markdown(_text(m), classes="assistant"))
                for tc in m.tool_calls or []:
                    self._info(f"  ● {tc['name']}({escape(_short_args(tc['args']))})")
        state = self.sophie.graph.get_state({"configurable": {"thread_id": tid}})
        self._todos(state.values.get("todos", []))
        self._info(f"resumed {tid}")
        self._status()

    # ------------------------------------------------------------------ actions

    def action_interrupt(self) -> None:
        if self.running:
            self.cancel = True
            self._info("interrupting…", "error")

    def action_cycle_mode(self) -> None:
        self.mode = "auto" if self.mode == "ask" else "ask"
        self._status()

    def action_toggle_output(self) -> None:
        if self.tool_widgets:
            w = list(self.tool_widgets.values())[-1]
            w.collapsed = not w.collapsed

    def action_toggle_sub(self) -> None:
        self.show_sub = not self.show_sub
        for w in self.query(".sub"):
            w.display = self.show_sub

    def action_decide(self, kind: str) -> None:
        # Only reachable while the prompt is unfocused (see _ask); typing y/n/a goes to the Input.
        if self.pending is None:
            return
        n = len(self.pending.get("action_requests", []))
        if kind == "auto":
            self.mode = "auto"
            kind = "approve"
        decision = {"type": "approve"} if kind == "approve" else {"type": "reject", "message": "The user declined this action."}
        if self.approval_widget is not None:
            self.approval_widget.border_subtitle = "approved" if kind == "approve" else "rejected"
        self.pending = None
        self.approval_widget = None
        self.query_one("#prompt", Input).focus()
        self._run(Command(resume={"decisions": [decision] * n}))

    # ------------------------------------------------------------------ the run

    def _run(self, payload) -> None:
        self.running, self.cancel, self.started = True, False, time.time()
        self._worker(payload)

    @work(thread=True, exclusive=True)
    def _worker(self, payload) -> None:
        cfg = {"configurable": {"thread_id": self.thread_id}, "recursion_limit": 300}
        interrupt = None
        try:
            for ns, mode, data in self.sophie.graph.stream(
                payload, cfg, stream_mode=["updates", "messages", "custom"], subgraphs=True
            ):
                if self.cancel:
                    break
                if mode == "messages":
                    chunk, meta = data
                    if not ns and isinstance(chunk, AIMessageChunk) and meta.get("langgraph_node") == "model":
                        piece = _text(chunk)
                        if piece:
                            self.call_from_thread(self._stream_text, piece)
                elif mode == "custom":
                    if isinstance(data, dict) and "tool" in data:
                        self.call_from_thread(self._sub_step, data)
                elif mode == "updates":
                    for node, upd in (data or {}).items():
                        if node == "__interrupt__":
                            interrupt = upd[0].value if upd else None
                        elif not ns and isinstance(upd, dict):
                            self.call_from_thread(self._apply_update, node, upd)
        except Exception as exc:  # noqa: BLE001 - surface any model/tool failure in the UI
            self.call_from_thread(self._info, f"error: {escape(str(exc))}", "error")
        self.call_from_thread(self._finish, interrupt)

    def _stream_text(self, piece: str) -> None:
        if self.stream_widget is None:
            self.stream_buf = ""
            self.stream_widget = Markdown("", classes="assistant")
            self._mount(self.stream_widget)
        self.stream_buf += piece
        if time.time() - self.stream_flush > 0.08:
            self.stream_flush = time.time()
            self.stream_widget.update(self.stream_buf)
            self.query_one("#log", VerticalScroll).scroll_end(animate=False)

    def _apply_update(self, node: str, upd: dict) -> None:
        msgs = upd.get("messages", []) or []
        msgs = getattr(msgs, "value", msgs)
        for m in msgs if isinstance(msgs, list) else [msgs]:
            # Resuming from an approval re-emits the paused AIMessage; draw each message once.
            if isinstance(m, AIMessage) and m.id and m.id in self.seen_ids:
                continue
            if isinstance(m, AIMessage):
                if m.id:
                    self.seen_ids.add(m.id)
                text = _text(m)
                if self.stream_widget is not None:
                    self.stream_widget.update(text or self.stream_buf)
                elif text.strip():
                    self._mount(Markdown(text, classes="assistant"))
                self.stream_widget = None
                usage = getattr(m, "usage_metadata", None) or {}
                self.tokens += usage.get("total_tokens", 0)
                for tc in m.tool_calls or []:
                    if tc["name"] == "write_todos":
                        continue
                    w = ToolCall(tc["name"], tc["args"])
                    self.tool_widgets[tc["id"]] = w
                    self._mount(w)
            elif isinstance(m, ToolMessage):
                w = self.tool_widgets.get(m.tool_call_id)
                if w is not None:
                    w.set_result(_text(m), error=getattr(m, "status", "") == "error")
        if "todos" in upd:
            self._todos(upd["todos"] or [])
        self._status()

    def _sub_step(self, data: dict) -> None:
        w = Static(Text(f"⎿ {data['subagent']} · {data['tool']}  {data['args'][:100]}"), classes="sub")
        w.display = self.show_sub
        self._mount(w)

    def _todos(self, todos: list) -> None:
        panel = self.query_one("#todos", Static)
        if not todos:
            panel.display = False
            return
        done = sum(t.get("status") == "completed" for t in todos)
        lines = [f"[b]Todos[/] [dim]{done}/{len(todos)}[/]"]
        lines += [f"{TODO_MARK.get(t.get('status'), '○')} {escape(t.get('content', ''))}" for t in todos]
        panel.update("\n".join(lines))
        panel.display = True

    def _finish(self, interrupt) -> None:
        self.running = False
        self.stream_widget = None
        if self.cancel:
            self._info("interrupted")
        elif interrupt:
            if self.mode == "auto":
                n = len(interrupt.get("action_requests", []))
                for r in interrupt.get("action_requests", []):
                    self._info(f"  auto-approved {r['name']}")
                self._run(Command(resume={"decisions": [{"type": "approve"}] * n}))
                return
            self._ask(interrupt)
        self._status()

    def _ask(self, req: dict) -> None:
        self.pending = req
        parts = []
        for r in req.get("action_requests", []):
            name, args = r["name"], r.get("args", {})
            if name == "edit_file":
                diff = "\n".join(
                    [f"--- {args.get('file_path')}"]
                    + [f"-{l}" for l in str(args.get("old_string", "")).splitlines()]
                    + [f"+{l}" for l in str(args.get("new_string", "")).splitlines()]
                )
                parts.append(Syntax(diff, "diff", theme="ansi_dark", word_wrap=True))
            elif name == "write_file":
                body = str(args.get("content", ""))
                parts.append(Text(f"write {args.get('file_path')} ({len(body.splitlines())} lines)", style="bold"))
                parts.append(Syntax("\n".join(body.splitlines()[:40]), "text", theme="ansi_dark", word_wrap=True))
            elif name == "execute":
                parts.append(Text(f"$ {args.get('command')}", style="bold"))
            else:
                parts.append(Text(f"{name} {json.dumps(args)[:400]}"))
        from rich.console import Group

        w = Static(Group(*parts), classes="approval")
        w.border_title = r"Approve?  \[y] yes  \[n] no  \[a] yes + auto-approve from now on"
        self.approval_widget = w
        self._mount(w)
        self.set_focus(None)


def run_tui(sophie: Sophie, checkpointer, auto_approve: bool = False) -> None:
    SophieApp(sophie, checkpointer, auto_approve=auto_approve).run()
