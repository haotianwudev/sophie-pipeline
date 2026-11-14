@echo off
rem SOPHIE terminal agent - runs in the directory you launch it from.
poetry -C F:\workspace\sophie-pipeline run python F:\workspace\sophie-pipeline\sophie_agent\sophie.py --cwd "%CD%" %*
