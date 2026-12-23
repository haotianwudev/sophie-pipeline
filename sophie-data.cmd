@echo off
rem SOPHIE with the Sophie data plugin: runs sophie-code inside this repo's poetry environment,
rem in the directory you launch it from. Copy to a folder on PATH (e.g. %USERPROFILE%\.local\bin).
poetry -C F:\workspace\sophie-pipeline run sophie --cwd "%CD%" %*
