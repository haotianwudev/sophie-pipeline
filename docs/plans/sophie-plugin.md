# Plan: sophie-pipeline as a SOPHIE plugin that SOPHIE can control

Status: steps 1-5 built 2026-12-24 (`jobs.toml`, `sophie_agent/ask.py`, `plugin/` 0.1.0: tools, `/pipeline`, the Pipeline tab); step 6 is in sophie-code. The user's decisions are at the end of this file. It follows the Poetry → uv switch (this repo, commit 880b419) and
sophie-code's plugin kit (v0.28.x, `PLUGIN_API` 1). Read sophie-code's `docs/DESIGN.md` §0 first; its rules apply.

## Why

Today SOPHIE reaches the pipeline only from the `sophie-data` window: the data plugin
(`sophie_agent/deep/plugin.py`) loads inside this repo's environment. A normal `sophie` window cannot do any
of these:
- see whether the jobs ran;
- read their logs;
- check how current each data product is;
- run an ETL;
- dry-run a sync;
- ask the core Sophie agents a question.

So when a backtest finds stale data, or a scheduled job fails, the most she can say is "tell the user". The goal
is that she can **look at and, when asked, operate the pipeline** from any window, behind the same approvals as
everything else, and never change what the Sophie website and app read without the user's say-so.

## The constraint that shapes it

The two environments cannot merge. The pipeline needs numpy 1.x and its own pins; SOPHIE's quant tools need
newer libraries. The research plugins solved this for qlib with `IsolatedEngine`: a process boundary and files.
The pipeline plugin does the same:

```
SOPHIE's env (sophie-code/.venv)                       pipeline env (sophie-pipeline/.venv)
 plugin "pipeline" (small, no heavy deps)  ── subprocess ──►  .venv/Scripts/python.exe <job script> [--dry-run]
   reads: jobs.toml, status files, logs      ◄── files ────   writes: status JSON, logs, data, Postgres
   asks: pipeline_ask → core agent one-shot ── subprocess ──►  python -m sophie_agent.ask --agent quant --json
```

Nothing in SOPHIE's env imports pipeline code. The pipeline never imports SOPHIE's quant code.

## The parts

### 1. A job registry in this repo: `jobs.toml`

This file is the one list of what the pipeline runs. SOPHIE, the scheduled tasks and the docs all read it, so a
new ETL is one entry.

```toml
[jobs.spx-chain-sync]
about   = "pull new SPX chain days from the GCS capture into the local unified archive"
run     = ["spx-option-snapshot/sync_live_chain.py"]
dry_run = ["spx-option-snapshot/sync_live_chain.py", "--dry-run"]
status  = "data/spx_chain_sync/sync_status.json"     # the Dataset.status convention: ok, summary, synced_at
log     = "data/spx_chain_sync/scheduler.log"
task    = "sophie-spx-chain-sync"                     # the Windows scheduled task that runs it
writes  = "local"                                     # local | postgres | cloud
takes   = "30 s"

[jobs.weekly-upload]
about   = "prices, facts, news, metrics, insider trades, line items, analyses, investment clock, quant trending"
run     = ["src/run_uploads_tickers_free.py"]
log     = "scheduler.log"
task    = "sophie-pipeline-upload"
writes  = "postgres"                                  # what the Sophie website and app read
takes   = "40 min"
```

Then one entry each for the investment clock, vol regime, quant trending, the theta backfill and the snapshot
ETL. The snapshot ETL runs on Cloud Run: `writes = "cloud"`, and only its status and logs are readable here.

### 2. A small plugin package in this repo: `plugin/` → `sophie-pipeline-plugin`

- Its own `pyproject.toml`. No dependencies beyond SOPHIE (in the dev group, like the research plugins). Installed
  into SOPHIE as a `pipeline` extra, a git source with `subdirectory = "plugin"`, so it never pulls the
  pipeline's dependencies.
- It finds the checkout from `SOPHIE_PIPELINE_DIR` (in SOPHIE's `.env`; default `F:\workspace\sophie-pipeline`).
  It stays off (`needs` / None) when that folder or its `.venv` is missing.
- It is built on the kit: `require_api(1)`, `list_command("/pipeline")`, `ViewerTab(shared_header=True)`,
  `atomic_write`, a short `PROMPT`, and tool replies that end with `Next:`.

### 3. What SOPHIE gets

| Tool | Access | What it does |
|---|---|---|
| `pipeline_status()` | read | Every job: its status file (`ok`, `summary`, when), the scheduled task's last run, result and next run (`schtasks /query`), and the log's last error line. Then the next step |
| `pipeline_logs(job, lines=80)` | read | The tail of a job's log |
| `pipeline_dry_run(job)` / `pipeline_run(job, overwrites)` | dry run: at once; a real run of a `local` or `postgres` job: asks first (a `postgres` approval names what it overwrites); `cloud` jobs are not run from here | Runs the job's command with the pipeline's python in a subprocess, under a per-job lock file, so it never overlaps the scheduled run. Captures the output to `logs/sophie-<job>-<time>.log`. Returns the status file after the run |
| `pipeline_ask(agent, task)` | read | One question to a core Sophie agent (`sophie-core`, `option-strategist`, `quant`) in the pipeline's env: `python -m sophie_agent.ask --agent <a> --json`, the same profiles the `sophie-data` window uses. The answer comes back as text; the core keeps its point-in-time clamp |

- **`/pipeline`**: the jobs as a numbered list (status, last run). A number shows a job's card: what it does,
  what it writes, last log lines. `/pipeline status` asks SOPHIE to check everything.
  `command_bridge.access`: `/pipeline` is `read`, `/pipeline run …` is `run`.
- **Viewer tab "Pipeline"**:
  - the jobs, with their state and last result, and the next scheduled runs;
  - each data product's freshness (the same status files the Data tab's datasets show);
  - a job's log tail.

  It is read-only, like every tab: runs go through SOPHIE, which asks first.
- **Prompt section, a few lines**: before a backtest that needs recent data, `pipeline_status`. When a product is
  stale, dry-run its job and ask before the real run. Never run a `postgres` job unasked. Scheduled tasks are the
  user's: SOPHIE never creates, changes or deletes them; she tells the user what to change.

### 4. What stays as it is

- The `sophie-data` window and its data plugin (`sophie_agent/deep/plugin.py`) remain the full interactive core
  agents with their toolkits, in the pipeline's env. `pipeline_ask` is the one-shot path from any window.
- The scheduled tasks keep running the scripts themselves. Generating them from `jobs.toml` is a possible later
  step, done by the user, not by SOPHIE.
- Cloud images and their `requirements.txt` files.

## Safety

- **Writes to Postgres** (what the Sophie website and app read): only `pipeline_run` on a `postgres` job, always
  behind approval, never in auto mode without the user having said so in the conversation, and never while
  that job's scheduled task is running (the lock).
- **No arbitrary commands**: only commands from `jobs.toml`, run with the pipeline's own python, with `cwd` = the
  checkout. Job names are validated against the registry, and no arguments come from the model except
  `dry_run`.
- **Secrets** stay in the pipeline's `.env`; the plugin never reads it. Subprocesses inherit a cleaned
  environment (`clean_env()` from sophie-code's `isolated.py`).
- **Point-in-time mode** (`--as-of`) gets only `pipeline_status` and `pipeline_ask`, which keeps its clamp.

## Build order (each a version with offline tests, a live check through SOPHIE, docs in both repos)

| Step | Repo | Result | Live check |
|---|---|---|---|
| 1 | pipeline | `jobs.toml` + a loader + tests (every entry's script exists and accepts `--dry-run` where declared) | `python -m src.jobs list` |
| 2 | pipeline | `sophie_agent/ask.py`: a one-shot core agent with JSON out | "quant: newest SPX close in the DB?" |
| 3 | pipeline `plugin/` | `pipeline_status`, `pipeline_logs`, `/pipeline`; the `pipeline` extra in sophie-code | "did last night's chain sync work?" from a normal `sophie` window |
| 4 | pipeline `plugin/` | `pipeline_run` (locks, approvals, the levels), `pipeline_ask` | "the chain is a day behind: fix it" → dry run → ask → sync |
| 5 | pipeline `plugin/` | the Pipeline viewer tab | the tab, screenshotted |
| 6 | sophie-code | wiki `how-it-works/pipeline` + `how-to-develop/sophie-data-plugin` updated; the options plugin's stale-chain step names `pipeline_run('spx-chain-sync')` | SOPHIE answers "how do I refresh the chain?" from her wiki |

## Decisions (the user, 2026-12-24)

1. **SOPHIE may run Postgres-writing jobs** (the weekly upload) with `pipeline_run`, always after the user approves
   that run. The approval names the tables it overwrites. Never in auto mode unless the user asked for that run
   in the conversation, and never while the job's scheduled task is running.
2. **No Cloud Run logs:** `/pipeline` and the tools cover the local jobs only. Cloud jobs (`writes = "cloud"`)
   are listed with their status file where one exists, and nothing more; no `gcloud` sign-in is needed.
