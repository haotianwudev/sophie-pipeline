"""One XunXiaoTong (Tushare relay) call at a time on this computer, whoever makes it: the pipeline's jobs, a backfill,
SOPHIE, another agent's script. Standard library only, so quant-wiki's `xunxiaotong_client.py` loads this same file
(never a copy of it).

    with relay_turn(pause=3.3):   # waits for the turn, then `pause` seconds after anyone's last call
        post(...)                 # the call itself holds the turn

The turn is an OS lock on `~/sophie-code-cache/locks/xunxiaotong.lock` (released by the OS when a process dies, so a
killed run cannot leave it taken); the time of the last call, by any process, is in `xunxiaotong.last`. So the relay's
20 calls a minute hold for all callers together, and two calls never reach it at once.
"""

from __future__ import annotations

import os
import time
from contextlib import contextmanager
from pathlib import Path

LOCKS = Path(os.environ.get("SOPHIE_HOME") or Path.home() / "sophie-code-cache") / "locks"
WAIT = 1800  # seconds to wait for the turn before giving up (a relay answer can take 300)


class RelayBusy(RuntimeError):
    """The turn did not come within WAIT seconds."""


def _take(fh) -> bool:
    fh.seek(0)
    if os.name == "nt":
        import msvcrt

        try:
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            return True
        except OSError:
            return False
    import fcntl

    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _give(fh) -> None:
    fh.seek(0)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


@contextmanager
def relay_turn(pause: float = 3.3, wait: float = WAIT, folder: Path | None = None):
    """Hold the computer's one turn at the relay, starting at least `pause` seconds after the last call by anyone."""
    folder = folder or LOCKS
    folder.mkdir(parents=True, exist_ok=True)
    last = folder / "xunxiaotong.last"
    with open(folder / "xunxiaotong.lock", "a+b") as fh:
        end = time.monotonic() + wait
        while not _take(fh):
            if time.monotonic() > end:
                raise RelayBusy(f"another program has held the XunXiaoTong relay for {wait:.0f} s ({folder / 'xunxiaotong.lock'})")
            time.sleep(0.5)
        try:
            try:
                before = float(last.read_text(encoding="utf-8").strip() or 0)
            except (OSError, ValueError):
                before = 0.0
            gap = before + pause - time.time()
            if gap > 0:
                time.sleep(min(gap, pause))
            yield
        finally:
            try:
                last.write_text(f"{time.time():.3f}", encoding="utf-8")
            finally:
                _give(fh)
