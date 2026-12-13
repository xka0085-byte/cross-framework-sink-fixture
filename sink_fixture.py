"""Local synthetic durable journal + idempotent sink for recovery-policy tests.

This fixture tests the external-effect boundary only. It does not import or run
LangGraph and does not perform network or business-system writes.
"""
from __future__ import annotations

import json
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
        self.lookup_observations: list[tuple[str, list[dict[str, Any]] | None]] = []
        with self._connect() as db:
            db.execute(
                "CREATE TABLE journal ("
                "operation_key TEXT PRIMARY KEY, state TEXT NOT NULL, "
                "expected_amount INTEGER, expected_attempt_id TEXT)"
            )
            db.execute(
                "CREATE TABLE sink ("
                "id INTEGER PRIMARY KEY, operation_key TEXT NOT NULL, "
                "amount INTEGER NOT NULL, attempt_id TEXT NOT NULL, "
                "payload TEXT NOT NULL)"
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

    @staticmethod
    def _expected_content(operation_key: str, payload: str) -> tuple[int, str]:
        data = json.loads(payload)
        if not isinstance(data, dict) or type(data.get("amount")) is not int:
            raise ValueError("payload must contain an integer amount")
        attempt_id = data.get("attempt_id", operation_key)
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("attempt_id must be a nonempty string")
        return data["amount"], attempt_id

    def _bind_expected(self, operation_key: str, amount: int, attempt_id: str) -> bool:
        """Persist first-dispatch content without replacing an existing expectation."""
        with self._connect() as db:
            row = db.execute(
                "SELECT state, expected_amount, expected_attempt_id FROM journal "
                "WHERE operation_key=?",
                (operation_key,),
            ).fetchone()
            if row is None:
                raise KeyError(f"no durable intent for {operation_key}")
            if row[0] == "NEEDS_REVIEW":
                return False
            if row[1] is None and row[2] is None:
                db.execute(
                    "UPDATE journal SET expected_amount=?, expected_attempt_id=? "
                    "WHERE operation_key=?",
                    (amount, attempt_id, operation_key),
                )
                return True
            return row[1] == amount and row[2] == attempt_id

    def lookup(self, operation_key: str) -> list[dict[str, Any]] | None:
        with self._connect() as db:
            rows = db.execute(
                "SELECT operation_key, amount, attempt_id, payload "
                "FROM sink WHERE operation_key=? ORDER BY id",
                (operation_key,),
            ).fetchall()
        value = [dict(row) for row in rows] if rows else None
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
        amount, attempt_id = self._expected_content(operation_key, payload)
        if not self._bind_expected(operation_key, amount, attempt_id):
            with self._connect() as db:
                db.execute(
                    "UPDATE journal SET state='NEEDS_REVIEW' WHERE operation_key=?",
                    (operation_key,),
                )
            return False
        with self._stats_lock:
            self.dispatch_count += 1
        if entered is not None:
            entered.set()
        if release is not None and not release.wait(gate_timeout):
            raise TimeoutError("held sink request was not released")

        inserted = False
        with self._connect() as db:
            cursor = db.execute(
                "INSERT INTO sink(operation_key, amount, attempt_id, payload) "
                "SELECT ?, ?, ?, ? WHERE NOT EXISTS "
                "(SELECT 1 FROM sink WHERE operation_key=?)",
                (operation_key, amount, attempt_id, payload, operation_key),
            )
            inserted = cursor.rowcount == 1
            db.execute(
                "UPDATE journal SET state='COMMITTED' "
                "WHERE operation_key=? AND state!='NEEDS_REVIEW'",
                (operation_key,),
            )
        if inserted:
            with self._stats_lock:
                self.commit_count += 1
        return inserted

    def recover(self, operation_key: str, payload: str) -> str:
        """Reconcile against first-dispatch content, never retry-supplied content."""
        amount, attempt_id = self._expected_content(operation_key, payload)
        rows = self.lookup(operation_key)
        with self._connect() as db:
            row = db.execute(
                "SELECT state, expected_amount, expected_attempt_id FROM journal "
                "WHERE operation_key=?",
                (operation_key,),
            ).fetchone()
            if row is None:
                raise KeyError(f"no durable intent for {operation_key}")
            current = str(row[0])
            if current == "NEEDS_REVIEW":
                return "NEEDS_REVIEW"
            expected_amount, expected_attempt_id = row[1], row[2]
            if ((expected_amount is not None or expected_attempt_id is not None)
                    and (expected_amount != amount or expected_attempt_id != attempt_id)):
                db.execute(
                    "UPDATE journal SET state='NEEDS_REVIEW' WHERE operation_key=?",
                    (operation_key,),
                )
                return "NEEDS_REVIEW"
            if rows is not None:
                if (expected_amount is not None and expected_attempt_id is not None
                        and len(rows) == 1 and rows[0]["operation_key"] == operation_key
                        and rows[0]["amount"] == expected_amount
                        and rows[0]["attempt_id"] == expected_attempt_id):
                    return "FOUND"
                db.execute(
                    "UPDATE journal SET state='NEEDS_REVIEW' WHERE operation_key=?",
                    (operation_key,),
                )
                return "NEEDS_REVIEW"
            if current in ("IN_FLIGHT", "COMMITTED"):
                return "UNRESOLVED"
            if current != "PREPARED":
                raise RuntimeError(f"unknown journal state: {current}")
            db.execute(
                "UPDATE journal SET state='IN_FLIGHT', "
                "expected_amount=?, expected_attempt_id=? "
                "WHERE operation_key=? AND state='PREPARED'",
                (amount, attempt_id, operation_key),
            )

        self.dispatch(operation_key, payload)
        return "DISPATCHED"

    def row_count(self, operation_key: str) -> int:
        with self._connect() as db:
            return int(db.execute(
                "SELECT count(*) FROM sink WHERE operation_key=?",
                (operation_key,),
            ).fetchone()[0])
