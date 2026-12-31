"""Run one China data job: free A-share and Hong Kong data into SOPHIE_QUANT_DATA.

    uv run python china-data/run.py --list                       # the jobs and their steps, in order
    uv run python china-data/run.py china-flows --dry-run        # what a run would do; asks no site, writes nothing
    uv run python china-data/run.py china-flows                  # the whole job
    uv run python china-data/run.py china-reports --step audit   # one step of it
    uv run python china-data/run.py china-fresh --values 2026-12-31   # that day's book values, within 5 days, saved once

Exit code 0 when every step finished, 1 when one stopped. The logic is src/tools/china_data.py; docs/china-data.md
says what each job holds.
"""

import argparse
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
sys.stdout.reconfigure(encoding="utf-8")

from src.tools import china_data as cd  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("job", nargs="?", choices=list(cd.JOBS))
    ap.add_argument("--list", action="store_true", help="the jobs and their steps")
    ap.add_argument("--dry-run", action="store_true", help="say what a run would do, write nothing")
    ap.add_argument("--step", default="", help="only this step of the job")
    ap.add_argument("--values", default="", metavar="DATE", help="china-fresh only: save the book values of DATE")
    a = ap.parse_args(argv)
    if a.list or not a.job:
        for job, steps in cd.JOBS.items():
            print(f"{job}: {', '.join(s.name for s in steps)}")
        return 0
    steps, name = cd.JOBS[a.job], a.job
    if a.values and a.job != "china-fresh":
        ap.error("--values belongs to china-fresh")
    if a.values:
        steps, name = [cd.Step("values", lambda: cd.fresh_values(a.values), "cn_paper/values", False)], "china-fresh-values"
    elif a.step:
        steps, name = [s for s in steps if s.name == a.step], f"{a.job}-{a.step}"
        if not steps:
            ap.error(f"{a.job} has the steps {', '.join(s.name for s in cd.JOBS[a.job])}")
    if a.dry_run:
        print(cd.plan(a.job))
        return 0
    status = cd.run_steps(name, steps)
    print("OK" if status["ok"] else "NOT FINISHED", "-", status["summary"])
    return 0 if status["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
