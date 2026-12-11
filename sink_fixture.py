"""Local synthetic durable journal + idempotent sink for recovery-policy tests.

This fixture tests the external-effect boundary only. It does not import or run
LangGraph and does not perform network or business-system writes.
"""
from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any


class SinkFixture:
    def __init__(self, path: str | Path):
        self.path = str(path)
        self._stats_lock = threading.Lock()
        self.dispatch_count = 0
        self.commit_count = 0
        self.lookup_observations: list[tuple[str, dict[str, Any] | None]] = []
        with self._connect() as db:
            db.execute(
                "CREATE TABLE journal ("
                "operation_key TEXT PRIMARY KEY, state TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE sink ("
                "operation_key TEXT PRIMARY KEY, payload TEXT NOT NULL)"
            )

    @contextmanager
    def _connect(self):
        db = sqlite3.connect(self.path, timeout=5, isolation_level="IMMEDIATE")
        db.row_factory = sqlite3.Row
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def prepare(self, operation_key: str) -> None:
        """Persist an intent before dispatch; operation_key is business-stable."""
        with self._connect() as db:
            db.execute(
                "INSERT INTO journal(operation_key, state) VALUES (?, 'PREPARED')",
                (operation_key,),
            )

    def mark_in_flight(self, operation_key: str) -> None:
        with self._connect() as db:
            result = db.execute(
                "UPDATE journal SET state='IN_FLIGHT' "
                "WHERE operation_key=? AND state='PREPARED'",
                (operation_key,),
            )
            if result.rowcount != 1:
                raise RuntimeError("operation was not in PREPARED state")

    def lookup(self, operation_key: str) -> dict[str, Any] | None:
        with self._connect() as db:
            row = db.execute(
                "SELECT operation_key, payload FROM sink WHERE operation_key=?",
                (operation_key,),
            ).fetchone()
        value = dict(row) if row is not None else None
        self.lookup_observations.append((operation_key, value))
        return value

    def state(self, operation_key: str) -> str | None:
        with self._connect() as db:
            row = db.execute(
                "SELECT state FROM journal WHERE operation_key=?",
                (operation_key,),
            ).fetchone()
        return None if row is None else str(row[0])

    def dispatch(
        self,
        operation_key: str,
        payload: str,
        *,
        entered: threading.Event | None = None,
        release: threading.Event | None = None,
        gate_timeout: float = 5,
    ) -> bool:
        """Dispatch once; optionally pause at the sink before its durable commit.

        Returns True only for the call that inserts the destination row. A
        duplicate dispatch with the same stable key is idempotent.
        """
        with self._stats_lock:
            self.dispatch_count += 1
        if entered is not None:
            entered.set()
        if release is not None and not release.wait(gate_timeout):
            raise TimeoutError("held sink request was not released")

        inserted = False
        with self._connect() as db:
            cursor = db.execute(
                "INSERT OR IGNORE INTO sink(operation_key, payload) VALUES (?, ?)",
                (operation_key, payload),
            )
            inserted = cursor.rowcount == 1
            db.execute(
                "UPDATE journal SET state='COMMITTED' WHERE operation_key=?",
                (operation_key,),
            )
        if inserted:
            with self._stats_lock:
                self.commit_count += 1
        return inserted

    def recover(self, operation_key: str, payload: str) -> str:
        """Resolve a missing lookup without racing an already claimed request."""
        if self.lookup(operation_key) is not None:
            return "FOUND"

        with self._connect() as db:
            row = db.execute(
                "SELECT state FROM journal WHERE operation_key=?",
                (operation_key,),
            ).fetchone()
            if row is None:
                raise KeyError(f"no durable intent for {operation_key}")
            current = str(row[0])
            if current == "IN_FLIGHT":
                return "UNRESOLVED"
            if current == "COMMITTED":
                # A committed journal without a sink row is inconsistent; do
                # not silently dispatch again.
                return "UNRESOLVED"
            if current != "PREPARED":
                raise RuntimeError(f"unknown journal state: {current}")
            claimed = db.execute(
                "UPDATE journal SET state='IN_FLIGHT' "
                "WHERE operation_key=? AND state='PREPARED'",
                (operation_key,),
            )
            if claimed.rowcount != 1:
                return "UNRESOLVED"

        self.dispatch(operation_key, payload)
        return "DISPATCHED"

    def row_count(self, operation_key: str) -> int:
        with self._connect() as db:
            return int(db.execute(
                "SELECT count(*) FROM sink WHERE operation_key=?",
                (operation_key,),
            ).fetchone()[0])
