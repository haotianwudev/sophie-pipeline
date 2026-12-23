# SOPHIE — the terminal agent

SOPHIE, the terminal coding agent that used to live in `sophie_agent/deep/`, is now its own repo:
**[github.com/haotianwudev/sophie-code](https://github.com/haotianwudev/sophie-code)** (local clone
`../sophie-code`). Its design doc, manual and progress log are there.

What stays here is the **Sophie data plugin**, `sophie_agent/deep/plugin.py`. It gives SOPHIE the
core agent's profiles (`sophie-core`, `option-strategist`, `quant`) as subagents behind its `task`
tool, through a one-node graph bridge, so the core keeps its `as_of` clamp and DataFrameStore.

| | |
|---|---|
| Registered as | entry point `sophie` in group `sophie_code.plugins` (`pyproject.toml`) |
| sophie-code dependency | `sophie-code = {path = "../sophie-code", develop = true}` |
| Launcher | `sophie-data.cmd`: runs `sophie` in this repo's poetry env, in the current directory |
| Point-in-time | `sophie-data --as-of 2023-06-30`: the plugin turns the shell off |
| Core change it relies on | the optional `callbacks=` on `SophieAgent.invoke`, used to stream progress |

Use plain `sophie` (installed with `uv tool`) for coding without Sophie data. It starts faster
and does not need this environment.
