# SOPHIE ETL

## Environment (uv)

Python packages are managed by **uv** (since 2026-12-24; Poetry before): `pyproject.toml` (`[project]`), `uv.lock`
and the repo's own `.venv` (Python 3.12).

```bash
uv sync                                   # create / refresh .venv from uv.lock (dev group included)
uv run python <script>                    # run anything in it, e.g. uv run python spx-option-snapshot/sync_live_chain.py --dry-run
.venv/Scripts/python.exe -m pytest -q test   # the offline suite
uv add <pkg> / uv lock --upgrade-package <pkg>   # dependencies: always through uv, commit uv.lock
```

- sophie-code (SOPHIE) is an editable path dependency (`../sophie-code`); `sophie-data.cmd` starts SOPHIE in this
  environment, with the Sophie data plugin (`sophie_agent/deep/plugin.py`).
- SOPHIE's job desk runs `.venv\Scripts\python.exe` directly (Windows tasks until 2027-01-01). Desk jobs are named `<layer>-<market>-<name>`: `seed-` (backfills, only when asked), `bronze-` (downloads), `silver-` (built tables, no network), `strat-` (paper records, never trades), `site-` (publishes to the Sophie website), `legacy-` (old feeds still read). E.g. `bronze-us-spx-chain`, `strat-us-spx-forward`, `strat-us-13f`, `site-us-investment-clock`, `site-us-stock-analysis`, and the China chain in `docs/china-data.md`. A `jobs.toml` entry's `desk =` names its desk job.
  The upload runner starts each step with the same interpreter (`sys.executable`).
- Cloud images (`Dockerfile`, `services/*/`) install from their own `requirements.txt`; uv does not change them.
- `numpy<2` and the other caps carried over from Poetry. `polygon-api-client` caps `certifi`, which keeps
  `deepagents` below the release that needs `certifi>=2026.10`; uv resolves that by itself (0.7.32 today).

## China data

`china-data/run.py` downloads free A-share and Hong Kong data for research into `SOPHIE_QUANT_DATA`, as five jobs in
`jobs.toml` (`china-market`, `china-hk`, `china-flows`, `china-reports`, `china-fresh`). What each holds and the order
to run them: `docs/china-data.md`.

## Plans

- `docs/plans/sophie-plugin.md`: the pipeline as a SOPHIE plugin she can control from any window. Built: `jobs.toml`
  (the job registry), `plugin/` (the `pipeline` plugin, SOPHIE's `pipeline` extra) and `python -m sophie_agent.ask`.
