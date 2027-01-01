"""Small helpers of the desk, standard library only (the desk runs without SOPHIE).

The locks are the same as sophie-code's `core/files.py` (same place, same OS locks), so a SOPHIE window that edits
jobs.json and this desk never write it at the same time."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from contextlib import contextmanager
from pathlib import Path

REPLACE_RETRIES = 50  # Windows refuses os.replace while another process has the target open: ~2.5 s of retries
LOCK_TIMEOUT = 60.0

_held = threading.local()  # lock files this thread holds: a nested file_lock on the same path does not wait on itself


def home() -> Path:
    """SOPHIE's folder (SOPHIE_HOME, default ~/sophie-code-cache): the jobs, their record and logs live in its jobs/."""
    return Path(os.environ.get("SOPHIE_HOME") or Path.home() / "sophie-code-cache").expanduser()


def load_env(path: Path | None = None) -> None:
    """SOPHIE's .env into the environment, without overriding what is set (the alerts need the Telegram settings)."""
    path = path or home() / ".env"
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v


def _replace(tmp: str, path: Path) -> None:
    for i in range(REPLACE_RETRIES):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:  # a reader in another process has it open (Windows): wait a moment
            if i == REPLACE_RETRIES - 1:
                raise
            time.sleep(0.05)


def atomic_write(path: Path | str, data: str | bytes) -> Path:
    """Write `data` (text as UTF-8, newlines unchanged; or bytes) to `path` atomically; make the folder."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        if isinstance(data, bytes):
            with os.fdopen(fd, "wb") as f:
                f.write(data)
        else:
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
                f.write(data)
        _replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    return path


def _try_lock(fh) -> bool:
    try:
        if os.name == "nt":
            import msvcrt

            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _unlock(fh) -> None:
    try:
        if os.name == "nt":
            import msvcrt

            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass


def lock_path(path: Path | str) -> Path:
    """Where the lock for `path` lives: the user's temp folder (`sophie-locks/`), as sophie-code puts it."""
    full = os.path.normcase(os.path.abspath(str(path)))
    digest = hashlib.sha1(full.encode("utf-8")).hexdigest()[:16]
    return Path(tempfile.gettempdir()) / "sophie-locks" / f"{Path(full).name or 'root'}-{digest}.lock"


def hold_lock(path: Path | str, lock: Path | None = None):
    """Take the lock for `path` without waiting and keep it until `drop_lock` or the end of the process. The open lock,
    or None when another holder has it."""
    lock = lock or lock_path(path)
    lock.parent.mkdir(parents=True, exist_ok=True)
    fh = open(lock, "a+b")
    if _try_lock(fh):
        return fh
    fh.close()
    return None


def drop_lock(fh) -> None:
    _unlock(fh)
    fh.close()


@contextmanager
def file_lock(path: Path | str, timeout: float = LOCK_TIMEOUT):
    """Hold the lock for `path` against every other process and thread (an OS lock: released when the process dies).
    Re-entrant within one thread. Raises TimeoutError after `timeout`."""
    lock = lock_path(path)
    lock.parent.mkdir(parents=True, exist_ok=True)
    key = str(lock)
    held = _held.__dict__.setdefault("paths", {})
    if held.get(key):
        held[key] += 1
        try:
            yield lock
        finally:
            held[key] -= 1
        return
    fh = open(lock, "a+b")
    try:
        deadline = time.monotonic() + timeout
        delay = 0.01
        while not _try_lock(fh):
            if time.monotonic() > deadline:
                raise TimeoutError(f"{lock} is held by another process for over {timeout:.0f} s")
            time.sleep(delay)
            delay = min(delay * 2, 0.2)
        held[key] = 1
        try:
            yield lock
        finally:
            held.pop(key, None)
            _unlock(fh)
    finally:
        fh.close()


def clean_env() -> dict:
    """The environment for a job: without this desk's Python settings, UTF-8 output."""
    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV")}
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def telegram_send(token: str, chat: int, text: str, timeout: float = 20) -> None:
    """One message through the Telegram Bot API (sendMessage)."""
    body = urllib.parse.urlencode({"chat_id": chat, "text": text[:4000]}).encode()
    with urllib.request.urlopen(f"https://api.telegram.org/bot{token}/sendMessage", data=body, timeout=timeout) as r:
        json.load(r)
