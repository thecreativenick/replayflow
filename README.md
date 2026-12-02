# replayflow

A durable workflow engine in Python, in the style of Temporal: you write a long-running
business process as an ordinary Python function (charge the card, wait three days, send a
reminder, ship), and it survives crashes, restarts and deploys. The engine records every
step in an event history and rebuilds the function's state by replaying it.

## Status

Early scaffold. Done so far:

- An append-only event history in SQLite (WAL, full fsync), one transaction per event, with
  an optimistic sequence check so two workers cannot both extend the same workflow.
- The replay engine: workflows are generators that yield commands; on every run the
  generator restarts from the top and gets recorded results back until it reaches new work.
- Activities with retries (failures are recorded per attempt; the final error is raised
  inside the workflow, which can catch it), durable timers with an injected clock, and
  at-least-once activity execution across crashes.
- Non-determinism detection: if changed workflow code yields a different command, or stops
  early, against an existing history, the engine refuses instead of guessing.

## Planned milestones

1. Workers and task queues: several worker processes pull workflow and activity tasks from
   the database with leases and heartbeats, so a dead worker's tasks are picked up again.
2. Signals and queries (send data into a running workflow, read its state), child
   workflows, cancellation, and saga-style compensation helpers.
3. Versioning: a `ctx.version()` API so workflow code can change while old runs continue,
   plus a replay tester that runs new code against stored histories before deploy.
4. History compaction with continue-as-new, so a workflow can run for years.
5. A localhost dashboard: list workflows, see each event history as a timeline, retry or
   terminate runs.

## Success bar

A chaos test runs 10,000 workflows on 4 worker processes while killing random workers every
few seconds; every workflow completes, no activity completion is ever lost, and the only
repeated activity runs are ones whose completion had not been committed.

## Development

```bash
pip install -e .[dev]
pytest
```
