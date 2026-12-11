# Always-On Personal Agent Harness

A dependency-free, GitHub-ready reference implementation of an always-on personal agent. The process sleeps, wakes for events, performs a short run, saves state, and sleeps again.

## Five primitives

| Primitive | Implementation | Purpose |
|---|---|---|
| Inbox | SQLite `inbox` table | One durable entry point for messages and timer events |
| Timers | SQLite `timers` table | Follow-up work becomes an inbox event |
| Memory | SQLite `memory` table | Notes survive process restarts |
| Permissions | `Permissions` policy | Safe capabilities are allow-listed |
| Outbox | SQLite `outbox` table | Output is persisted before delivery |

## Run

Requires Python 3.10+. No third-party packages are needed.

```bash
python agent_harness.py
```

Try:

```text
remember I prefer concise explanations
show memory
remind me in 5 seconds: check the inbox
```

Or run a one-shot command:

```bash
python agent_harness.py --message "remember submit the project"
```

## Architecture

```mermaid
flowchart LR
  S[Event sources] --> I[Durable inbox]
  T[Timer scheduler] --> I
  I --> W[Single worker]
  W --> M[Memory]
  W --> P[Permissions]
  P --> A[Agent SDK adapter]
  A --> O[Outbox]
  O --> U[User or channel]
  U --> I
```

Timers do not call the agent directly. They write to the same inbox used by every trigger, giving the system one retry, ordering, and deduplication path. The worker lease prevents two workers from processing the same inbox at once, and deterministic timer source IDs prevent duplicate timer events.

## Connecting a real SDK

Replace `DemoAgent.run()` with an adapter for Claude, OpenAI, or another model. Keep the harness around it: load relevant memory, expose tools, check every tool call through `Permissions`, write the result to the outbox, and leave failed events pending for retry. Keep API keys outside the agent process in a secret store or tool proxy.

## Submission demo

1. Start the program and show `remember` and `show memory`.
2. Schedule a reminder and show that the timer becomes an inbox event.
3. Stop and restart the program; show that SQLite preserved memory.
4. Explain the worker lease, permission boundary, and durable outbox.
5. Point out the SDK adapter boundary and production next steps: authentication, encrypted secrets, audit logs, approval UI, retries, rate limits, and health checks.

## Honest scope

This is an educational harness, not a production service. It is deliberately deterministic and requires no API key, so an evaluator can clone and run it immediately.
