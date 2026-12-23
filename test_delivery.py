import sqlite3
import tempfile
import unittest
from contextlib import closing
from http import HTTPStatus
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from delivery import DeliveryError, DeliveryQueue


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "events.db"
        self.event = ("evt-1", "https://example.org/hook", b"\x00\xff", {"trace": ["a"]})
        self.send = Mock(side_effect=DeliveryError("timeout"))
        self.queue = DeliveryQueue(self.path, self.send, max_attempts=2)

    def test_exhaustion_and_replay_after_restart(self):
        self.assertFalse(self.queue.deliver(*self.event))
        self.assertEqual(self.send.call_count, 2)
        sender = Mock()
        reopened = DeliveryQueue(self.path, sender)
        self.assertEqual(reopened.list_dead_letters(), [{
            "event_id": "evt-1", "target_url": self.event[1], "payload": self.event[2],
            "metadata": self.event[3], "attempts": 2, "last_error": "timeout",
        }])
        self.assertTrue(reopened.replay("evt-1"))
        sender.assert_called_once_with(*self.event)
        self.assertEqual(self.queue.list_dead_letters(), [])
        with self.assertRaises(KeyError):
            self.queue.replay("evt-1")

    def test_failed_replay_keeps_one_record(self):
        self.queue.deliver(*self.event)
        with self.assertRaises(ValueError):
            self.queue.deliver(*self.event)
        self.assertEqual(self.send.call_count, 2)
        self.send.side_effect = DeliveryError("unavailable")
        self.assertFalse(self.queue.replay("evt-1"))
        row, = self.queue.list_dead_letters()
        self.assertEqual((row["attempts"], row["last_error"]), (4, "unavailable"))

    def test_transient_recovery(self):
        self.send.side_effect = [DeliveryError("busy"), None]
        self.assertTrue(self.queue.deliver(*self.event))
        self.assertEqual(self.queue.list_dead_letters(), [])

    def test_attempts_survive_restart_and_successful_replay(self):
        self.send.side_effect = [DeliveryError("busy", status_code=HTTPStatus.SERVICE_UNAVAILABLE), DeliveryError("timeout")]
        queue = DeliveryQueue(self.path, self.send, max_attempts=2, record_history=True)
        self.assertFalse(queue.deliver(*self.event))
        with self.assertRaises(ValueError):
            queue.deliver(*self.event)
        reopened = DeliveryQueue(self.path, Mock(return_value=204), record_history=True)
        self.assertTrue(reopened.replay("evt-1"))
        rows = reopened.attempt_history("evt-1")
        self.assertEqual([(r["status_code"], r["error"]) for r in rows],
                         [(503, "busy"), (None, "timeout"), (204, None)])
        for row in rows:
            self.assertEqual(set(row), {"timestamp", "latency_ms", "status_code", "error"})
            self.assertEqual(datetime.fromisoformat(row["timestamp"]).tzinfo, timezone.utc)
            self.assertGreaterEqual(row["latency_ms"], 0)
        self.assertEqual(reopened.list_dead_letters(), [])
        self.assertEqual(reopened.attempt_history("missing"), [])

    def test_history_is_opt_in_and_scoped_to_event(self):
        self.send.side_effect = [None, True, None, 201]
        self.assertTrue(self.queue.deliver(*self.event))
        self.assertEqual(self.queue.attempt_history("evt-1"), [])
        queue = DeliveryQueue(self.path, self.send, record_history=True)
        for key in ("evt-1", "evt-1", "evt-2"):
            self.assertTrue(queue.deliver(key, *self.event[1:]))
        self.assertEqual([r["status_code"] for r in queue.attempt_history("evt-1")], [None, None])
        self.assertEqual(queue.attempt_history("evt-2")[0]["status_code"], 201)

    def test_latency_excludes_other_attempts(self):
        self.send.side_effect = [DeliveryError("busy"), 200]
        queue = DeliveryQueue(self.path, self.send, record_history=True)
        with patch("delivery.perf_counter", side_effect=[1, 1.125, 3, 3.25]):
            self.assertTrue(queue.deliver(*self.event))
        self.assertEqual([r["latency_ms"] for r in queue.attempt_history("evt-1")], [125, 250])

    def test_failed_queue_write_rolls_back_only_the_final_attempt(self):
        queue = DeliveryQueue(self.path, self.send, max_attempts=2, record_history=True)
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("""
                CREATE TRIGGER reject_insert BEFORE INSERT ON dead_letters
                BEGIN SELECT RAISE(ABORT, 'write failed'); END
            """)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "write failed"):
            queue.deliver(*self.event)
        self.assertEqual(self.send.call_count, 2)
        self.assertEqual(len(queue.attempt_history("evt-1")), 1)
        self.assertEqual(queue.list_dead_letters(), [])
