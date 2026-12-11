#!/usr/bin/env python3
"""Always-on personal-agent harness: inbox, timers, memory, permissions, outbox.

Dependency-free reference implementation. Replace DemoAgent.run() with a call
to Claude, OpenAI, or another SDK while keeping the durable harness around it.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class Event:
    event_id: str
    kind: str
    payload: dict[str, Any]


class Store:
    """Durable state store. Every external trigger enters the inbox first."""

    def __init__(self, path: str | os.PathLike[str] = "agent_state.db") -> None:
        self._lock = threading.RLock()
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS inbox (
          event_id TEXT PRIMARY KEY, source_id TEXT UNIQUE NOT NULL,
          kind TEXT NOT NULL, payload TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending', created_at TEXT NOT NULL,
          processed_at TEXT
        );
        CREATE TABLE IF NOT EXISTS timers (
          timer_id TEXT PRIMARY KEY, due_at REAL NOT NULL,
          payload TEXT NOT NULL, repeat_seconds REAL, completed_at TEXT
        );
        CREATE TABLE IF NOT EXISTS memory (
          memory_id INTEGER PRIMARY KEY AUTOINCREMENT,
          category TEXT NOT NULL, value TEXT NOT NULL, created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS outbox (
          message_id TEXT PRIMARY KEY, channel TEXT NOT NULL,
          payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
          created_at TEXT NOT NULL, sent_at TEXT
        );
        CREATE TABLE IF NOT EXISTS approvals (
          approval_id TEXT PRIMARY KEY, capability TEXT NOT NULL,
          payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
          created_at TEXT NOT NULL, decided_at TEXT
        );
        CREATE TABLE IF NOT EXISTS leases (
          name TEXT PRIMARY KEY, owner TEXT NOT NULL, expires_at REAL NOT NULL
        );
        """)
        self.db.commit()

    def enqueue(self, kind: str, payload: dict[str, Any], source_id: str | None = None) -> str:
        source_id = source_id or str(uuid.uuid4())
        event_id = str(uuid.uuid4())
        with self._lock:
            self.db.execute(
                "INSERT OR IGNORE INTO inbox VALUES (?, ?, ?, ?, 'pending', ?, NULL)",
                (event_id, source_id, kind, json.dumps(payload), utc_now()),
            )
            self.db.commit()
            return str(self.db.execute("SELECT event_id FROM inbox WHERE source_id=?", (source_id,)).fetchone()[0])

    def pending_events(self, limit: int = 20) -> list[Event]:
        with self._lock:
            rows = self.db.execute("SELECT * FROM inbox WHERE status='pending' ORDER BY created_at LIMIT ?", (limit,)).fetchall()
        return [Event(r["event_id"], r["kind"], json.loads(r["payload"])) for r in rows]

    def finish_event(self, event_id: str) -> None:
        with self._lock:
            self.db.execute("UPDATE inbox SET status='done', processed_at=? WHERE event_id=?", (utc_now(), event_id))
            self.db.commit()

    def remember(self, category: str, value: Any) -> None:
        with self._lock:
            self.db.execute("INSERT INTO memory(category,value,created_at) VALUES (?,?,?)", (category, json.dumps(value), utc_now()))
            self.db.commit()

    def recall(self, category: str) -> list[Any]:
        with self._lock:
            rows = self.db.execute("SELECT value FROM memory WHERE category=? ORDER BY memory_id", (category,)).fetchall()
        return [json.loads(r[0]) for r in rows]

    def schedule(self, delay: float, payload: dict[str, Any], repeat_seconds: float | None = None) -> str:
        timer_id = str(uuid.uuid4())
        with self._lock:
            self.db.execute("INSERT INTO timers VALUES (?,?,?,?,NULL)", (timer_id, time.time() + delay, json.dumps(payload), repeat_seconds))
            self.db.commit()
        return timer_id

    def move_due_timers_to_inbox(self) -> int:
        """Convert timers to inbox events; deterministic IDs make retries safe."""
        moved = 0
        with self._lock:
            rows = self.db.execute("SELECT * FROM timers WHERE completed_at IS NULL AND due_at<=?", (time.time(),)).fetchall()
            for row in rows:
                source = f"timer:{row['timer_id']}:{row['due_at']}"
                self.enqueue("timer", json.loads(row["payload"]), source)
                repeat = row["repeat_seconds"]
                if repeat:
                    next_due = row["due_at"] + repeat
                    while next_due <= time.time():
                        next_due += repeat
                    self.db.execute("UPDATE timers SET due_at=? WHERE timer_id=?", (next_due, row["timer_id"]))
                else:
                    self.db.execute("UPDATE timers SET completed_at=? WHERE timer_id=?", (utc_now(), row["timer_id"]))
                moved += 1
            self.db.commit()
        return moved

    def outbox(self, channel: str, payload: dict[str, Any]) -> str:
        message_id = str(uuid.uuid4())
        with self._lock:
            self.db.execute("INSERT INTO outbox VALUES (?,?,?,'pending',?,NULL)", (message_id, channel, json.dumps(payload), utc_now()))
            self.db.commit()
        return message_id

    def pending_outbox(self) -> list[sqlite3.Row]:
        with self._lock:
            return list(self.db.execute("SELECT * FROM outbox WHERE status='pending' ORDER BY created_at"))

    def mark_sent(self, message_id: str) -> None:
        with self._lock:
            self.db.execute("UPDATE outbox SET status='sent', sent_at=? WHERE message_id=?", (utc_now(), message_id))
            self.db.commit()

    def request_approval(self, capability: str, payload: dict[str, Any]) -> str:
        approval_id = str(uuid.uuid4())
        with self._lock:
            self.db.execute("INSERT INTO approvals VALUES (?,?,?,'pending',?,NULL)", (approval_id, capability, json.dumps(payload), utc_now()))
            self.db.commit()
        return approval_id

    def acquire_lease(self, owner: str, ttl: float = 30.0) -> bool:
        with self._lock:
            now = time.time()
            cur = self.db.execute("""INSERT INTO leases VALUES ('worker',?,?)
              ON CONFLICT(name) DO UPDATE SET owner=excluded.owner, expires_at=excluded.expires_at
              WHERE leases.expires_at<? OR leases.owner=excluded.owner""", (owner, now + ttl, now))
            self.db.commit()
            return cur.rowcount == 1

    def release_lease(self, owner: str) -> None:
        with self._lock:
            self.db.execute("UPDATE leases SET expires_at=0 WHERE name='worker' AND owner=?", (owner,))
            self.db.commit()


class Permissions:
    """Safe-by-default capability policy; credentials stay outside the agent."""

    def __init__(self, store: Store) -> None:
        self.store = store
        self.allowed = {"remember", "schedule", "send_message"}

    def authorize(self, capability: str, payload: dict[str, Any]) -> bool:
        if capability in self.allowed:
            return True
        self.store.request_approval(capability, payload)
        self.store.outbox("console", {"text": f"Approval required before: {capability}"})
        return False


class DemoAgent:
    """SDK boundary. Replace run() with your model call."""

    def __init__(self, store: Store, permissions: Permissions) -> None:
        self.store, self.permissions = store, permissions

    def run(self, event: Event) -> None:
        text = str(event.payload.get("text", "")).strip()
        lower = text.lower()
        if lower.startswith("remember "):
            note = text[9:].strip()
            if self.permissions.authorize("remember", {"note": note}):
                self.store.remember("notes", note)
                self.store.outbox("console", {"text": f"Remembered: {note}"})
        elif lower == "show memory":
            self.store.outbox("console", {"text": json.dumps(self.store.recall("notes"))})
        elif lower.startswith("remind me in "):
            rest = text[13:]
            amount, separator, message = rest.partition(":")
            number, _, unit = amount.strip().partition(" ")
            factors = {"second": 1, "seconds": 1, "minute": 60, "minutes": 60}
            try:
                delay = float(number) * factors.get(unit.lower(), 1)
            except ValueError:
                self.store.outbox("console", {"text": "Use: remind me in 10 seconds: take a break"})
            else:
                if separator and self.permissions.authorize("schedule", {"message": message.strip()}):
                    self.store.schedule(delay, {"text": message.strip()})
                    self.store.outbox("console", {"text": f"Reminder scheduled in {delay:g} seconds."})
        else:
            self.store.outbox("console", {"text": f"Received: {text}"})


class Harness:
    def __init__(self, store: Store, poll_seconds: float = 0.5) -> None:
        self.store, self.agent = store, DemoAgent(store, Permissions(store))
        self.poll_seconds = poll_seconds
        self.owner = f"worker-{uuid.uuid4()}"
        self.stop = threading.Event()

    def run_once(self) -> bool:
        if not self.store.acquire_lease(self.owner):
            return False
        events = self.store.pending_events(1)
        if not events:
            self.store.release_lease(self.owner)
            return False
        event = events[0]
        try:
            self.agent.run(event)
            self.store.finish_event(event.event_id)
            return True
        except Exception as exc:
            self.store.outbox("console", {"text": f"Run failed; event will retry: {exc}"})
            return False
        finally:
            self.store.release_lease(self.owner)

    def dispatch_outbox(self) -> None:
        for row in self.store.pending_outbox():
            payload = json.loads(row["payload"])
            print(f"OUTBOX [{row['channel']}]: {payload.get('text', payload)}", flush=True)
            self.store.mark_sent(row["message_id"])

    def run_forever(self) -> None:
        print("Always-on harness running. Type a message; Ctrl+C stops it.")
        while not self.stop.is_set():
            self.store.move_due_timers_to_inbox()
            self.run_once()
            self.dispatch_outbox()
            time.sleep(self.poll_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=os.environ.get("AGENT_DB", "agent_state.db"))
    parser.add_argument("--message", help="enqueue one message and exit")
    args = parser.parse_args()
    store, harness = Store(args.db), None
    harness = Harness(store)
    if args.message:
        store.enqueue("user_message", {"text": args.message})
        harness.run_once()
        harness.dispatch_outbox()
        return
    import sys
    threading.Thread(target=harness.run_forever, daemon=True).start()
    try:
        for line in sys.stdin:
            if line.strip():
                store.enqueue("user_message", {"text": line.strip()})
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
