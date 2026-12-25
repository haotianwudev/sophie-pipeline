@echo off
rem SOPHIE with the Sophie data plugin: runs sophie-code inside this repo's uv environment (.venv, from uv.lock),
rem in the directory you launch it from. Copy to a folder on PATH (e.g. %USERPROFILE%\.local\bin).
uv run --project F:\workspace\sophie-pipeline sophie --cwd "%CD%" %*
