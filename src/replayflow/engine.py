"""The replay engine.

A workflow is a generator function. It yields commands (run an activity, sleep) and gets
the results sent back in. The engine never keeps workflow state in memory between runs:
to continue a workflow it starts the generator again from the top and feeds it the results
recorded in the history, until it reaches a command the history has no result for. Then it
executes that command for real and records the outcome.

Rules this gives workflow code: it must be deterministic (same results in, same commands
out). If replay produces a different command than the history recorded, the engine raises
NonDeterminismError instead of guessing.

Activities run at least once: "ActivityScheduled" is committed before the activity runs and
"ActivityCompleted" after, so a crash in between runs the activity again on recovery.
"""

from __future__ import annotations

import time
import traceback
from dataclasses import dataclass, field
from typing import Any, Callable

from .history import History


@dataclass(frozen=True)
class ActivityCall:
    name: str
    args: tuple = ()
    max_attempts: int = 3


@dataclass(frozen=True)
class Sleep:
    seconds: float


class ActivityError(Exception):
    """Raised inside the workflow when an activity failed on every attempt."""


class NonDeterminismError(Exception):
    pass


class Context:
    """Passed to workflow functions to build commands."""

    def activity(self, name: str, *args, max_attempts: int = 3) -> ActivityCall:
        return ActivityCall(name, tuple(args), max_attempts)

    def sleep(self, seconds: float) -> Sleep:
        return Sleep(seconds)


@dataclass
class RunResult:
    status: str  # "completed", "failed", "waiting"
    result: Any = None
    wake_at: float | None = None  # for "waiting": when the next timer fires


@dataclass
class Engine:
    history: History
    workflows: dict[str, Callable] = field(default_factory=dict)
    activities: dict[str, Callable] = field(default_factory=dict)
    clock: Callable[[], float] = time.time

    def workflow(self, fn: Callable) -> Callable:
        self.workflows[fn.__name__] = fn
        return fn

    def activity(self, fn: Callable) -> Callable:
        self.activities[fn.__name__] = fn
        return fn

    def start(self, workflow_id: str, name: str, *args) -> RunResult:
        if name not in self.workflows:
            raise KeyError(f"unknown workflow {name!r}")
        self.history.create(workflow_id, name, list(args))
        return self.run(workflow_id)

    def run(self, workflow_id: str) -> RunResult:
        """Replay the workflow and drive it forward as far as it can go right now."""
        events = self.history.events(workflow_id)
        if not events:
            raise KeyError(f"no workflow {workflow_id!r}")
        start = events[0].payload
        for e in events:
            if e.type == "WorkflowCompleted":
                return RunResult("completed", e.payload["result"])
            if e.type == "WorkflowFailed":
                return RunResult("failed", e.payload["error"])
        gen = self.workflows[start["name"]](Context(), *start["args"])
        cursor = 1  # next history event to match against
        seq = len(events)
        to_send: tuple[str, Any] = ("send", None)

        def record(type_, payload):
            nonlocal seq
            ev = self.history.append(workflow_id, seq, type_, payload)
            events.append(ev)
            seq += 1
            return ev

        while True:
            try:
                kind, value = to_send
                cmd = gen.send(value) if kind == "send" else gen.throw(ActivityError(value))
            except StopIteration as stop:
                if cursor < len(events):
                    raise NonDeterminismError(
                        f"workflow returned, but history has more events from seq "
                        f"{events[cursor].seq} ({events[cursor].type})") from None
                record("WorkflowCompleted", {"result": stop.value})
                return RunResult("completed", stop.value)
            except Exception as exc:  # the workflow itself raised
                record("WorkflowFailed", {"error": f"{type(exc).__name__}: {exc}"})
                return RunResult("failed", f"{type(exc).__name__}: {exc}")

            if isinstance(cmd, ActivityCall):
                outcome, cursor = self._activity(cmd, events, cursor, record)
                to_send = outcome
            elif isinstance(cmd, Sleep):
                outcome, cursor = self._sleep(cmd, events, cursor, record)
                if outcome is None:
                    fire_at = events[cursor - 1].payload["fire_at"]
                    return RunResult("waiting", wake_at=fire_at)
                to_send = outcome
            else:
                raise TypeError(f"workflow yielded {cmd!r}, not a command")

    # command handlers: each returns (what to send into the generator, new cursor)

    def _expect(self, events, cursor, type_, payload):
        if cursor >= len(events):
            return None
        ev = events[cursor]
        if ev.type != type_ or any(ev.payload.get(k) != v for k, v in payload.items()):
            raise NonDeterminismError(
                f"replay produced {type_} {payload}, but history event {ev.seq} is "
                f"{ev.type} {ev.payload}")
        return ev

    def _activity(self, cmd: ActivityCall, events, cursor, record):
        desc = {"name": cmd.name, "args": list(cmd.args)}
        if self._expect(events, cursor, "ActivityScheduled", desc) is None:
            record("ActivityScheduled", desc)
        cursor += 1
        attempt = 0
        while True:
            attempt += 1
            if cursor < len(events):
                ev = events[cursor]
                cursor += 1
                if ev.type == "ActivityCompleted":
                    return ("send", ev.payload["result"]), cursor
                if ev.type == "ActivityFailed":
                    if ev.payload["final"]:
                        return ("throw", ev.payload["error"]), cursor
                    continue
                raise NonDeterminismError(f"unexpected {ev.type} after ActivityScheduled")
            fn = self.activities.get(cmd.name)
            try:
                if fn is None:
                    raise KeyError(f"unknown activity {cmd.name!r}")
                result = fn(*cmd.args)
            except Exception as exc:
                final = attempt >= cmd.max_attempts
                record("ActivityFailed", {"attempt": attempt, "final": final,
                                          "error": f"{type(exc).__name__}: {exc}",
                                          "trace": traceback.format_exc(limit=3)})
                cursor += 1
                if final:
                    return ("throw", f"{type(exc).__name__}: {exc}"), cursor
                continue
            record("ActivityCompleted", {"result": result})
            return ("send", result), cursor + 1

    def _sleep(self, cmd: Sleep, events, cursor, record):
        started = self._expect(events, cursor, "TimerStarted", {"seconds": cmd.seconds})
        if started is None:
            started = record("TimerStarted", {"seconds": cmd.seconds,
                                              "fire_at": self.clock() + cmd.seconds})
        cursor += 1
        if cursor < len(events):
            if events[cursor].type != "TimerFired":
                raise NonDeterminismError(f"unexpected {events[cursor].type} after TimerStarted")
            return ("send", None), cursor + 1
        if self.clock() >= started.payload["fire_at"]:
            record("TimerFired", {})
            return ("send", None), cursor + 1
        return None, cursor

    def run_due(self) -> dict[str, RunResult]:
        """Recovery and timers: drive every running workflow forward once."""
        return {wid: self.run(wid) for wid in self.history.running()}
