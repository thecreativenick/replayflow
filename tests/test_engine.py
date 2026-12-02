import pytest

from replayflow import ConcurrentUpdate, Engine, History, NonDeterminismError


class Crash(BaseException):
    """Simulates the worker process dying (not caught by the engine's except Exception)."""


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def make_engine(path, clock=None, calls=None, crash_on=None):
    eng = Engine(History(str(path)), clock=clock or Clock())
    calls = calls if calls is not None else []

    @eng.activity
    def charge(order_id, amount):
        calls.append(("charge", order_id))
        if crash_on == "charge":
            raise Crash()
        return {"charge_id": f"ch-{order_id}", "amount": amount}

    @eng.activity
    def ship(order_id):
        calls.append(("ship", order_id))
        if crash_on == "ship":
            raise Crash()
        return f"tracking-{order_id}"

    attempts = []

    @eng.activity
    def flaky(succeed_on):
        """Fails until its succeed_on-th call."""
        calls.append(("flaky",))
        attempts.append(1)
        if len(attempts) < succeed_on:
            raise ConnectionError("try again")
        return "ok"

    @eng.workflow
    def order(ctx, order_id, amount):
        payment = yield ctx.activity("charge", order_id, amount)
        yield ctx.sleep(3600)  # wait an hour before shipping
        tracking = yield ctx.activity("ship", order_id)
        return {"payment": payment["charge_id"], "tracking": tracking}

    @eng.workflow
    def retrying(ctx, succeed_on):
        try:
            return (yield ctx.activity("flaky", succeed_on, max_attempts=3))
        except Exception as e:
            return f"gave up: {e}"

    eng.calls = calls
    return eng


def test_runs_until_timer_then_resumes(tmp_path):
    clock = Clock()
    eng = make_engine(tmp_path / "h.db", clock)
    r = eng.start("o1", "order", "o1", 25)
    assert r.status == "waiting" and r.wake_at == 1000 + 3600
    assert eng.run("o1").status == "waiting"  # replay does not re-run the charge
    assert eng.calls == [("charge", "o1")]
    clock.t += 3600
    r = eng.run("o1")
    assert r.status == "completed"
    assert r.result == {"payment": "ch-o1", "tracking": "tracking-o1"}
    assert eng.calls == [("charge", "o1"), ("ship", "o1")]
    assert [e.type for e in eng.history.events("o1")] == [
        "WorkflowStarted", "ActivityScheduled", "ActivityCompleted", "TimerStarted",
        "TimerFired", "ActivityScheduled", "ActivityCompleted", "WorkflowCompleted"]
    assert eng.run("o1").result == r.result  # completed workflows just report


def test_recovery_after_crash_in_a_new_process(tmp_path):
    db = tmp_path / "h.db"
    clock = Clock()
    eng = make_engine(db, clock, crash_on="ship")
    eng.start("o2", "order", "o2", 10)
    clock.t += 4000
    with pytest.raises(Crash):
        eng.run("o2")
    eng.history.close()

    # A fresh engine on the same database: charge must not run again; ship runs again
    # (it was scheduled but never completed: at-least-once).
    calls = []
    eng2 = make_engine(db, clock, calls=calls)
    results = eng2.run_due()
    assert results["o2"].status == "completed"
    assert calls == [("ship", "o2")]


def test_crash_before_charge_completes_reruns_charge(tmp_path):
    db = tmp_path / "h.db"
    eng = make_engine(db, crash_on="charge")
    with pytest.raises(Crash):
        eng.start("o3", "order", "o3", 5)
    eng.history.close()
    calls = []
    eng2 = make_engine(db, calls=calls)
    assert eng2.run("o3").status == "waiting"
    assert calls == [("charge", "o3")]
    assert [e.type for e in eng2.history.events("o3")][:3] == [
        "WorkflowStarted", "ActivityScheduled", "ActivityCompleted"]


def test_retries_then_success_or_error_into_workflow(tmp_path):
    eng = make_engine(tmp_path / "a.db")
    assert eng.start("r1", "retrying", 3).result == "ok"
    types = [e.type for e in eng.history.events("r1")]
    assert types.count("ActivityFailed") == 2
    eng = make_engine(tmp_path / "b.db")
    assert eng.start("r2", "retrying", 10).result == "gave up: ConnectionError: try again"
    assert eng.run("r2").result == "gave up: ConnectionError: try again"
    assert len(eng.calls) == 3


def test_changed_workflow_code_is_detected(tmp_path):
    db = tmp_path / "h.db"
    eng = make_engine(db)
    eng.start("o4", "order", "o4", 7)

    def order(ctx, order_id, amount):  # new version: charges a different amount
        yield ctx.activity("charge", order_id, amount * 2)

    eng.workflows["order"] = order
    with pytest.raises(NonDeterminismError, match="ActivityScheduled"):
        eng.run("o4")

    def order_v3(ctx, order_id, amount):  # new version: stops early
        yield ctx.activity("charge", order_id, amount)
        return "done"

    eng.workflows["order"] = order_v3
    with pytest.raises(NonDeterminismError, match="more events"):
        eng.run("o4")


def test_workflow_exception_is_recorded(tmp_path):
    eng = make_engine(tmp_path / "h.db")

    @eng.workflow
    def broken(ctx):
        yield ctx.activity("ship", "x")
        raise RuntimeError("bad input")

    r = eng.start("b1", "broken")
    assert r.status == "failed" and r.result == "RuntimeError: bad input"
    assert eng.history.status("b1") == "failed"
    assert eng.history.running() == []


def test_history_guards(tmp_path):
    h = History(str(tmp_path / "h.db"))
    h.create("w", "order", [])
    with pytest.raises(ValueError):
        h.create("w", "order", [])
    h.append("w", 1, "X", {})
    with pytest.raises(ConcurrentUpdate):
        h.append("w", 1, "Y", {})
    assert [e.type for e in h.events("w")] == ["WorkflowStarted", "X"]
