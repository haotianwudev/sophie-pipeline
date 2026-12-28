# Working on sophie-pipeline

The data pipeline behind Sophie, and SOPHIE's `pipeline` plugin (`plugin/`) and data plugin (`sophie_agent/deep/plugin.py`).
Before any change:

1. Read `README.md` (environment, jobs) and the matching page in `docs/`. `jobs.toml` is the registry of jobs.
2. For `plugin/` or the data plugin, also read sophie-code's `docs/DESIGN.md` §0 and SOPHIE's own wiki
   (`F:\workspace\sophie-wiki`): `how-to-develop/pipeline-plugin` or `how-to-develop/sophie-data-plugin`.
3. Any research starts with the checklist in that wiki, `research/rules`.
4. Dependencies only through uv. Tests: `.venv/Scripts/python.exe -m pytest -q test`; the plugin's own in `plugin/tests`.
5. Scheduled jobs write logs and data here: commit only the files you changed, by name.
6. **This repo is public.** Before a push, check the diff for keys, private settings and wiki text.
