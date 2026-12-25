"""The scheduled upload runners run each step with their own interpreter (sys.executable), not through a package
manager: the job then works in whatever environment runs it (uv's .venv since 2026-12-24, Poetry's before)."""

import subprocess
import sys

import pytest


@pytest.mark.parametrize("module", ["src.run_uploads_tickers_free", "src.run_uploads_tickers"])
def test_upload_runner_steps_use_the_same_interpreter(module, monkeypatch, tmp_path):
    import importlib

    mod = importlib.import_module(module)
    calls = []
    monkeypatch.setattr(subprocess, "run", lambda cmd, **kw: calls.append(cmd))
    if hasattr(mod, "LOGS_DIR"):
        monkeypatch.setattr(mod, "LOGS_DIR", tmp_path)
    monkeypatch.setattr(sys, "argv", ["x"])
    try:
        mod.main()
    except SystemExit:
        pass
    assert calls, "no step ran"
    assert all(c[0] == sys.executable for c in calls), [c[:2] for c in calls]
    assert not any("poetry" in str(part) for c in calls for part in c)
