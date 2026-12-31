@echo off
rem Weekly China data (Windows task sophie-china-weekly): the china-market, china-hk, china-flows and china-reports jobs of
rem jobs.toml, in the order of docs/china-data.md. They share one lock; a site that refuses stops its job, the next week tries again.
setlocal
set PYTHONIOENCODING=utf-8
cd /d "%~dp0.."
set PY=.venv\Scripts\python.exe
set LOG=data\china_data\weekly.log
if not exist data\china_data mkdir data\china_data
set CODE=0
for %%j in (china-market china-hk china-flows china-reports) do (
  echo ==== %DATE% %TIME% %%j >> "%LOG%"
  "%PY%" china-data\run.py %%j >> "%LOG%" 2>&1
  if errorlevel 1 set CODE=1
)
echo weekly exit %CODE% >> "%LOG%"
exit /b %CODE%
