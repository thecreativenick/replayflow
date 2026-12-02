"""Append-only event history in SQLite.

Each workflow run is a sequence of events. Events are never updated or deleted; the state of
a workflow is whatever replaying its events produces. Every append is its own transaction,
so after a crash the history holds exactly the events that were committed.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    workflow_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    type TEXT NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (workflow_id, seq)
);
CREATE TABLE IF NOT EXISTS workflows (
    workflow_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    status TEXT NOT NULL  -- running, completed, failed
);
"""


@dataclass(frozen=True)
class Event:
    seq: int
    type: str
    payload: dict[str, Any]


class History:
    def __init__(self, path: str = ":memory:"):
        self.db = sqlite3.connect(path, isolation_level=None)  # explicit transactions only
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)

    def create(self, workflow_id: str, name: str, args: list) -> None:
        with self._tx():
            try:
                self.db.execute("INSERT INTO workflows VALUES (?, ?, 'running')",
                                (workflow_id, name))
            except sqlite3.IntegrityError:
                raise ValueError(f"workflow {workflow_id!r} already exists") from None
            self._insert(workflow_id, 0, "WorkflowStarted", {"name": name, "args": args})

    def append(self, workflow_id: str, expected_seq: int, type: str, payload: dict) -> Event:
        """Append at expected_seq. Fails if someone else appended first (optimistic lock)."""
        with self._tx():
            (last,) = self.db.execute(
                "SELECT COALESCE(MAX(seq), -1) FROM events WHERE workflow_id = ?",
                (workflow_id,)).fetchone()
            if last + 1 != expected_seq:
                raise ConcurrentUpdate(f"{workflow_id}: expected seq {expected_seq}, "
                                       f"history is at {last + 1}")
            self._insert(workflow_id, expected_seq, type, payload)
            if type in ("WorkflowCompleted", "WorkflowFailed"):
                status = "completed" if type == "WorkflowCompleted" else "failed"
                self.db.execute("UPDATE workflows SET status = ? WHERE workflow_id = ?",
                                (status, workflow_id))
        return Event(expected_seq, type, payload)

    def events(self, workflow_id: str) -> list[Event]:
        rows = self.db.execute(
            "SELECT seq, type, payload FROM events WHERE workflow_id = ? ORDER BY seq",
            (workflow_id,)).fetchall()
        return [Event(s, t, json.loads(p)) for s, t, p in rows]

    def status(self, workflow_id: str) -> str | None:
        row = self.db.execute("SELECT status FROM workflows WHERE workflow_id = ?",
                              (workflow_id,)).fetchone()
        return row[0] if row else None

    def running(self) -> list[str]:
        return [r[0] for r in self.db.execute(
            "SELECT workflow_id FROM workflows WHERE status = 'running' ORDER BY workflow_id")]

    def close(self) -> None:
        self.db.close()

    def _insert(self, workflow_id, seq, type, payload):
        self.db.execute("INSERT INTO events VALUES (?, ?, ?, ?)",
                        (workflow_id, seq, type, json.dumps(payload, sort_keys=True)))

    def _tx(self):
        return _Transaction(self.db)


class ConcurrentUpdate(Exception):
    pass


class _Transaction:
    def __init__(self, db):
        self.db = db

    def __enter__(self):
        self.db.execute("BEGIN IMMEDIATE")

    def __exit__(self, exc_type, exc, tb):
        self.db.execute("COMMIT" if exc_type is None else "ROLLBACK")
        return False
