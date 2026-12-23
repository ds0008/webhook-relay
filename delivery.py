"""Persistent dead letters for a single delivery worker.

Supply a sender that accepts (event_id, target_url, payload_bytes, metadata)
and raises DeliveryError on failure. Use a sanitized error message and a
finite request timeout. The sender owns transport, target policy and backoff.
"""

import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from time import perf_counter


class DeliveryError(Exception):
    """A transport failure safe to report to the operator."""

    def __init__(self, *args, status_code=None):
        super().__init__(*args)
        self.status_code = status_code


class DeliveryQueue:
    def __init__(self, database, send, *, max_attempts=3, record_history=False):
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        self.database = database
        self.send = send
        self.record_history = record_history
        self.max_attempts = max_attempts
        with closing(sqlite3.connect(database)) as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS dead_letters (
                    event_id TEXT PRIMARY KEY NOT NULL,
                    target_url TEXT NOT NULL,
                    payload BLOB NOT NULL,
                    metadata TEXT NOT NULL,
                    last_error TEXT NOT NULL,
                    attempts INTEGER NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS delivery_attempts (
                    id INTEGER PRIMARY KEY,
                    event_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    latency_ms REAL NOT NULL,
                    status_code INTEGER,
                    error TEXT
                )
            """)
            db.execute("""
                CREATE INDEX IF NOT EXISTS attempts_by_event ON delivery_attempts(event_id)
            """)

    def attempt_history(self, event_id):
        """Return recorded sends in attempt order, including replays."""
        with closing(sqlite3.connect(self.database)) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("""
                SELECT timestamp, latency_ms, status_code, error
                FROM delivery_attempts WHERE event_id = ? ORDER BY id
            """, (event_id,))
            return [dict(row) for row in rows]

    def deliver(self, event_id, target_url, payload, metadata=None):
        """Return True on success or False after persisting an exhausted event."""
        encoded = json.dumps({} if metadata is None else metadata, allow_nan=False)
        with closing(sqlite3.connect(self.database)) as db:
            if db.execute("SELECT 1 FROM dead_letters WHERE event_id = ?", (event_id,)).fetchone():
                raise ValueError("Event already queued. Use replay(event_id).")
        return self._attempt(event_id, target_url, payload, encoded, previous=0)

    def _attempt(self, event_id, url, payload, encoded, previous):
        with closing(sqlite3.connect(self.database)) as db:
            for number in range(1, self.max_attempts + 1):
                metadata = json.loads(encoded)
                if self.record_history:
                    timestamp = datetime.now(timezone.utc).isoformat()
                    start = perf_counter()
                try:
                    status = self.send(event_id, url, payload, metadata)
                except DeliveryError as exc:
                    status = exc.status_code
                    error = str(exc)
                else:
                    error = None

                # Commit each attempt before retrying, never holding a write lock
                # during a send. The final row and queue change commit together.
                with db:
                    if self.record_history:
                        latency = (perf_counter() - start) * 1000
                        code = int(status) if isinstance(status, int) and 100 <= status <= 599 else None
                        db.execute("""
                            INSERT INTO delivery_attempts
                                (event_id, timestamp, latency_ms, status_code, error)
                            VALUES (?, ?, ?, ?, ?)
                        """, (event_id, timestamp, latency, code, error))
                    if error is None:
                        if previous:
                            db.execute("DELETE FROM dead_letters WHERE event_id = ?", (event_id,))
                        return True
                    if number == self.max_attempts:
                        self._dead_letter(db, event_id, url, payload, encoded, error)
        return False

    def _dead_letter(self, db, event_id, url, payload, encoded, last_error):
        db.execute("""
            INSERT INTO dead_letters
                (event_id, target_url, payload, metadata, last_error, attempts)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO UPDATE SET
                attempts = dead_letters.attempts + excluded.attempts,
                last_error = excluded.last_error
        """, (event_id, url, payload, encoded, last_error, self.max_attempts))

    def list_dead_letters(self):
        with closing(sqlite3.connect(self.database)) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("SELECT * FROM dead_letters ORDER BY event_id")
            return [dict(row, metadata=json.loads(row["metadata"])) for row in rows]

    def replay(self, event_id):
        """Remove the original only after successful delivery."""
        with closing(sqlite3.connect(self.database)) as db:
            row = db.execute("""
                SELECT target_url, payload, metadata, attempts
                FROM dead_letters WHERE event_id = ?
            """, (event_id,)).fetchone()
        if row is None:
            raise KeyError(event_id)
        return self._attempt(event_id, *row)
