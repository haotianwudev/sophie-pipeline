"""Runs one pipeline job in the background, started by jobs.start with the pipeline's own python:

    <python> runner.py <lock> <log> <record> <timeout> -- <python> <script> [args...]

It runs the command with its output in <log>, then writes <record> (job, exit, started, ended, log) and removes
<lock>, whatever happens. Standard library only; it imports nothing from the pipeline or SOPHIE.
"""

import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path


def main(argv: list[str]) -> int:
    lock, log, record, timeout = Path(argv[0]), Path(argv[1]), Path(argv[2]), int(argv[3])
    cmd = argv[argv.index("--") + 1:]
    started = datetime.now().isoformat(timespec="seconds")
    code = None
    try:
        with log.open("w", encoding="utf-8", errors="replace") as fh:
            fh.write(f"# started {started}: {' '.join(cmd)}\n")
            fh.flush()
            try:
                code = subprocess.run(cmd, stdout=fh, stderr=subprocess.STDOUT, timeout=timeout).returncode
            except subprocess.TimeoutExpired:
                fh.write(f"\n# stopped after {timeout} s\n")
                code = "timeout"
    finally:
        name = record.stem.rsplit("-", 2)[0]
        rec = {"job": name, "exit": code, "started": started, "ended": datetime.now().isoformat(timespec="seconds"),
               "log": log.name, "command": cmd[1:]}
        tmp = record.with_suffix(".tmp")
        tmp.write_text(json.dumps(rec, indent=2), encoding="utf-8")
        tmp.replace(record)
        lock.unlink(missing_ok=True)
    return 0 if code == 0 else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
