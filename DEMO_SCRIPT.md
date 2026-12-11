# 3-minute demonstration script

## 0:00–0:20 — Goal

“This is an always-on agent harness. It is usually asleep, wakes for an event, performs a short run, persists the result, and sleeps again.”

## 0:20–1:00 — Architecture

Show the README diagram. Explain the inbox, timers, memory, permissions, and outbox. Emphasize that every trigger enters the inbox.

## 1:00–1:40 — Memory and output

Run `python agent_harness.py` and enter `remember I want short status updates`, then `show memory`. Point out that memory is stored in SQLite and output is delivered through the outbox.

## 1:40–2:20 — Timer wake-up

Enter `remind me in 5 seconds: check the inbox`. Explain that the scheduler moves the due timer into the inbox and the worker handles it like any other event.

## 2:20–2:45 — Restart

Stop and restart the process, then use `show memory`. Explain that durable state survives a process restart and deterministic IDs prevent duplicate timer events.

## 2:45–3:00 — Code and limitations

Show `Store`, `Permissions`, `DemoAgent`, and `Harness`. Explain that `DemoAgent` is the SDK boundary. For production, add authentication, encrypted secrets, approvals, audit logs, retries, rate limits, and a real channel adapter.
