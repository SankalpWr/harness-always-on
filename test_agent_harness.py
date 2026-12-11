import tempfile
import unittest
from pathlib import Path

from agent_harness import Harness, Store


class HarnessTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name) / "test.db")
        self.harness = Harness(self.store, poll_seconds=0.01)

    def tearDown(self):
        self.temp.cleanup()

    def test_memory_survives_in_store(self):
        self.store.enqueue("user_message", {"text": "remember test note"})
        self.harness.run_once()
        self.assertEqual(self.store.recall("notes"), ["test note"])

    def test_timer_becomes_inbox_event(self):
        self.store.schedule(0, {"text": "timer fired"})
        self.store.move_due_timers_to_inbox()
        self.assertTrue(any(e.kind == "timer" for e in self.store.pending_events()))

    def test_duplicate_timer_source_is_ignored(self):
        self.store.schedule(0, {"text": "once"})
        self.store.move_due_timers_to_inbox()
        self.store.move_due_timers_to_inbox()
        self.assertEqual(len(self.store.pending_events()), 1)


if __name__ == "__main__":
    unittest.main()
