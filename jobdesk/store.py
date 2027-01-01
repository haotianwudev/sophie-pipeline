"""The record of the desk (`SOPHIE_HOME/jobs/jobs.sqlite`).

    due      one row each time a job was due or asked for: for which day, how it stands, its deadline
    runs     every attempt, with its command, times and exit code
    events   who did what and when; rows are only ever added, and the database refuses to change them
    seen     up to when each job's schedule was looked at, so a restart neither repeats nor loses a day

Any process may read it and ask for a run; only the desk starts one."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from jobdesk.spec import folder

OPEN = ("waiting", "running")
FINAL = ("ok", "failed", "stopped", "missed", "held", "skipped")

SCHEMA = """
CREATE TABLE IF NOT EXISTS due (
  id INTEGER PRIMARY KEY, job TEXT NOT NULL, asof TEXT NOT NULL, fire TEXT NOT NULL, how TEXT NOT NULL,
  status TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', attempts INTEGER NOT NULL DEFAULT 0, next_try TEXT,
  deadline TEXT, alerted INTEGER NOT NULL DEFAULT 0, late INTEGER NOT NULL DEFAULT 0, ended TEXT, UNIQUE (job, fire, how));
CREATE INDEX IF NOT EXISTS due_open ON due (status);
CREATE INDEX IF NOT EXISTS due_job ON due (job, id);
CREATE TABLE IF NOT EXISTS runs (
  id INTEGER PRIMARY KEY, due INTEGER NOT NULL, job TEXT NOT NULL, attempt INTEGER NOT NULL, command TEXT NOT NULL,
  started TEXT NOT NULL, ended TEXT, result TEXT NOT NULL DEFAULT 'running', detail TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS runs_due ON runs (due);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY, at TEXT NOT NULL, job TEXT NOT NULL, kind TEXT NOT NULL, who TEXT NOT NULL, text TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS events_keep BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'the event log is never changed'); END;
CREATE TRIGGER IF NOT EXISTS events_stay BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT, 'the event log is never changed'); END;
CREATE TABLE IF NOT EXISTS seen (job TEXT PRIMARY KEY, upto TEXT NOT NULL, rule TEXT NOT NULL);
"""


def stamp(moment: datetime) -> str:
    """UTC to the second, always in one shape, so texts compare as times."""
    return moment.astimezone(timezone.utc).isoformat(timespec="seconds")


def moment(text: str) -> datetime:
    return datetime.fromisoformat(text)


class Store:
    def __init__(self, home: Path) -> None:
        self.folder = folder(home)
        self.runs_folder = self.folder / "runs"
        self.path = self.folder / "jobs.sqlite"

    @property
    def exists(self) -> bool:
        return self.path.is_file()

    @contextmanager
    def open(self):
        """One transaction: all of it is kept, or none."""
        self.runs_folder.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        try:
            db.row_factory = sqlite3.Row
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'seen'").fetchone():
                db.executescript(SCHEMA)
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                db.execute("ROLLBACK")
                raise
            db.execute("COMMIT")
        finally:
            db.close()

    def read(self, sql: str, args=()) -> list[dict]:
        if not self.exists:
            return []
        with self.open() as db:
            return [dict(r) for r in db.execute(sql, args)]

    # files of one attempt
    def file(self, run: int, kind: str) -> Path:
        """kind: job (what to run), log, done (how it ended), lock (held while it lives), stop (asks it to stop)"""
        return self.runs_folder / f"{run}.{kind}"


def event(db, at: datetime, job: str, kind: str, text: str, who: str = "desk") -> None:
    db.execute("INSERT INTO events (at, job, kind, who, text) VALUES (?, ?, ?, ?, ?)", (stamp(at), job, kind, who, text))


def add_due(db, job: str, asof: str, fire: datetime, how: str, status: str = "waiting", reason: str = "", deadline: datetime | None = None,
            ended: datetime | None = None) -> int | None:
    """The new row's id, or None when that moment is already in the record."""
    cur = db.execute("INSERT OR IGNORE INTO due (job, asof, fire, how, status, reason, deadline, ended) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                     (job, asof, stamp(fire), how, status, reason, stamp(deadline) if deadline else None, stamp(ended) if ended else None))
    return cur.lastrowid if cur.rowcount else None


def put(db, table: str, row: int, **values) -> None:
    db.execute(f"UPDATE {table} SET {', '.join(f'{k} = ?' for k in values)} WHERE id = ?", (*values.values(), row))


def command(run: dict) -> str:
    return " ".join(json.loads(run["command"]))
