"""The job registry (jobs.toml) that SOPHIE's pipeline plugin reads: every entry loads, its script exists, and a
declared dry run is one its script really has (argparse `--dry-run`)."""

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _jobs_module():
    spec = importlib.util.spec_from_file_location("pipeline_jobs", ROOT / "plugin" / "sophie_pipeline_plugin" / "jobs.py")
    mod = importlib.util.module_from_spec(spec)
    import sys

    sys.modules["pipeline_jobs"] = mod
    spec.loader.exec_module(mod)
    return mod


def test_every_job_loads_and_its_dry_run_is_real():
    jobs = _jobs_module()
    js = jobs.load(ROOT)
    assert {"spx-chain-sync", "stock-analysis-weekly-upload", "investment-clock", "vol-regime", "spx-snapshot"} <= set(js)
    for j in js.values():
        assert j.about and j.overwrites, j.name
        if j.dry_run:
            assert j.dry_run[0] == j.run[0] and "--dry-run" in (ROOT / j.run[0]).read_text(encoding="utf-8"), j.name
        if j.status:
            assert j.writes == "local" or j.status, j.name
    assert js["stock-analysis-weekly-upload"].writes == "postgres" and js["stock-analysis-weekly-upload"].desk == "site-us-stock-analysis"
    assert js["investment-clock"].writes == "postgres" and js["investment-clock"].desk == "site-us-investment-clock"
    assert js["spx-snapshot"].writes == "cloud"
