"""Runs one attempt of a job, in its own process: <python> -I worker.py <folder> <run id>

It reads <id>.job, holds <id>.lock while it lives, writes the command's output to <id>.log, and at the end writes <id>.done
({"result", "detail", "ended"}). A file <id>.stop ends the command. The desk may close, restart or be updated meanwhile: it
finds the result later. Standard library only, nothing from SOPHIE, and all imports at the top, so an update cannot change it
while it runs."""

import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ON_WINDOWS = os.name == "nt"
if ON_WINDOWS:
    import msvcrt
else:
    import fcntl

LOOK = 0.25   # seconds between looks at the command and the stop file


def hold(path: Path):
    """Hold the lock file until this process ends. The desk may be testing it at this very moment: try for a few seconds."""
    fh = open(path, "a+b")
    for _ in range(50):
        try:
            if ON_WINDOWS:
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fh
        except OSError:
            time.sleep(0.1)
    return None


def end_tree(child: subprocess.Popen) -> None:
    """End the command and everything it started."""
    if ON_WINDOWS:
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(child.pid)], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)
    else:
        try:
            os.killpg(child.pid, signal.SIGTERM)
            child.wait(5)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            pass
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    child.wait()


def missing_output(outputs: list, cwd: str, since: float) -> str:
    """The first promised output this run did not write: '' when all are there. A folder counts when something in it is new."""
    for name in outputs:
        path = Path(cwd, name)
        try:
            if path.is_dir():
                new = any(p.stat().st_mtime >= since for p in path.iterdir())
            else:
                new = path.stat().st_size > 0 and path.stat().st_mtime >= since
        except OSError:
            return f"it did not write {name}"
        if not new:
            return f"{name} is empty or was not updated"
    return ""


def run(folder: Path, number: str, job: dict) -> tuple:
    """(result, detail): ok | failed | stopped"""
    stop, began = folder / f"{number}.stop", time.time()
    with open(folder / f"{number}.log", "ab") as log:
        log.write(f"# {datetime.now().astimezone().isoformat(timespec='seconds')}: {' '.join(job['command'])}\n".encode("utf-8"))
        log.flush()
        try:
            child = subprocess.Popen(job["command"], cwd=job["cwd"], stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                     start_new_session=not ON_WINDOWS)
        except (OSError, ValueError) as exc:
            log.write(f"# could not start: {exc}\n".encode("utf-8"))
            return "failed", f"could not start: {exc}"
        limit = time.monotonic() + job["timeout"]
        while child.poll() is None:
            if stop.exists():
                end_tree(child)
                return "stopped", "stopped on request"
            if time.monotonic() > limit:
                end_tree(child)
                return "failed", f"stopped after its limit of {job['timeout'] // 60} min"
            time.sleep(LOOK)
    if child.returncode:
        return "failed", f"exit {child.returncode}"
    gap = missing_output(job["outputs"], job["cwd"], began - 2)   # some disks keep times to 2 seconds
    return ("failed", f"exit 0, but {gap}") if gap else ("ok", "")


def main(argv: list) -> int:
    folder, number = Path(argv[0]), argv[1]
    lock = hold(folder / f"{number}.lock")
    if lock is None:
        return 1
    try:
        result, detail = run(folder, number, json.loads((folder / f"{number}.job").read_text(encoding="utf-8")))
    except Exception as exc:  # noqa: BLE001 - whatever happens, the desk must learn how it ended
        result, detail = "failed", f"{type(exc).__name__}: {exc}"
    part = folder / f"{number}.part"
    part.write_text(json.dumps({"result": result, "detail": detail, "ended": datetime.now(timezone.utc).isoformat(timespec="seconds")}), encoding="utf-8")
    os.replace(part, folder / f"{number}.done")
    return 0 if result == "ok" else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
