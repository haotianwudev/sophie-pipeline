# sophie-pipeline-plugin

SOPHIE's plugin for the Sophie data pipeline (this repo). It lets any SOPHIE window see the pipeline's jobs and,
when asked, run them. It lives in `plugin/` of sophie-pipeline and is installed into **SOPHIE's** environment as her
`pipeline` extra (a git source with `subdirectory = "plugin"`). It reaches the pipeline only through the
pipeline's own python (`<checkout>/.venv`) in a subprocess, so none of the pipeline's dependencies come with it.
The design and the user's decisions are in `../docs/plans/sophie-plugin.md`.

## What SOPHIE gets

| | Access | What |
|---|---|---|
| `pipeline_status(job="")` | read | each job: what it is for, what it writes, its status file, the job on SOPHIE's job desk that runs it on a schedule (last result, next run), SOPHIE's last run, whether it is running |
| `pipeline_logs(job, lines=80)` | read | the tail of a job's newest log |
| `pipeline_dry_run(job)` | at once | the job's dry run; it writes nothing (jobs that have one) |
| `pipeline_run(job, overwrites)` | **asks first** | a real run in the background, under a per-job lock; `overwrites` must repeat what the job replaces, so the approval shows it; refused for Cloud Run jobs and while the job runs |
| `pipeline_ask(agent, question, as_of="")` | read | one question to a core Sophie agent (`sophie-core`, `option-strategist`, `quant`) via `python -m sophie_agent.ask` |
| `/pipeline` | | the jobs as a numbered list; a number shows a job's card (state, what it overwrites, the log tail) |
| viewer tab **Pipeline** | read-only | the jobs, their state and next runs, each job's log |

The jobs are `../jobs.toml`: one entry per job, with `run`, optional `dry_run`, `writes` (`local` | `postgres` |
`cloud`), `overwrites`, `status`, `log`, `task`, `takes` and `timeout`. Point-in-time mode (`--as-of`) gets only
status, logs and `pipeline_ask`, which always asks as of the session's date.

## Rules it keeps

- Real runs only after the user approves them. A `postgres` job changes what the Sophie website and app read, so
  SOPHIE starts one only when the user asked for that run.
- Schedules live on SOPHIE's job desk (`sophie jobs`, the Jobs tab). A scheduled job names its desk job in `jobs.toml` (`desk`);
  the plugin reads the desk and never changes it. The Pipeline tab is the catalogue: what each job writes, its status, its log.
- Only commands from `jobs.toml`, with the pipeline's python, in the checkout. The model passes only the job name.

## Develop

```
uv pip install -e F:\workspace\sophie-pipeline\plugin --python F:\workspace\sophie-code\.venv   # into SOPHIE
F:\workspace\sophie-code\.venv\Scripts\python.exe -m pytest -q          # from plugin/: offline tests
F:\workspace\sophie-code\.venv\Scripts\python.exe -m sophie_pipeline_plugin.jobs status   # the real jobs
```

The checkout is found from `SOPHIE_PIPELINE_DIR`, else a `sophie-pipeline` folder next to sophie-code's.
