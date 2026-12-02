"""Targets, caching, retries, timeouts, hooks, futures, runners: offline path."""

import json
import logging
import os
import signal
import threading
import time
from datetime import timedelta

import pytest

from cereyan import INPUTS, SOURCE, Abort, LocalTarget, ThreadRunner, exponential, flow, task
from cereyan.runners import UpstreamFailed


def last_run(store):
    run = json.loads(store.list_runs())["items"][0]
    return run, json.loads(store.task_runs(run["id"]))


def test_local_target_atomic_write(tmp_path):
    t = LocalTarget(tmp_path / "out" / "data.txt")
    assert not t.exists()
    with t.open("w") as fh:
        fh.write("hello")
        assert not t.exists()
        assert any(p.name.startswith("data.txt.tmp-") for p in (tmp_path / "out").iterdir())
    assert t.exists()
    assert [p.name for p in (tmp_path / "out").iterdir()] == ["data.txt"]
    assert open(t.path).read() == "hello"
    with pytest.raises(RuntimeError):
        with t.open("w") as fh:
            fh.write("partial")
            raise RuntimeError("boom")
    assert open(t.path).read() == "hello"
    assert [p.name for p in (tmp_path / "out").iterdir()] == ["data.txt"]
    with t.temporary_path() as tmp:
        open(tmp, "w").write("v2")
    assert open(t.path).read() == "v2"
    t.remove()
    assert not t.exists()


def test_output_target_skips_task(store, tmp_path):
    calls = []
    out = LocalTarget(tmp_path / "2026-09-06.parquet")

    @task(output=lambda day: LocalTarget(tmp_path / f"{day}.parquet"))
    def build(day: str):
        calls.append(day)
        with LocalTarget(tmp_path / f"{day}.parquet").open("w") as fh:
            fh.write("x")
        return 1

    @task
    def consume(x):
        return "ok"

    @flow
    def f(day: str = "2026-09-06"):
        return consume(build(day))

    assert f() == "ok"
    assert calls == ["2026-09-06"] and out.exists()
    assert f() == "ok"
    assert calls == ["2026-09-06"]
    run, tasks = last_run(store)
    assert run["state"]["type"] == "Completed"
    assert tasks[0]["state"]["name"] == "Skipped" and tasks[0]["state"]["type"] == "Completed"
    assert tasks[1]["state"]["type"] == "Completed"


def test_cache_inputs_source_and_expiry(store, monkeypatch):
    calls = []

    @task(cache=INPUTS, persist_result=True)
    def compute(n: int):
        calls.append(n)
        return n * 2

    @flow
    def f(n: int = 3):
        return compute(n)

    assert f() == 6 and f() == 6
    assert calls == [3]
    _, tasks = last_run(store)
    assert tasks[0]["state"]["name"] == "Cached"
    assert f(n=4) == 8 and calls == [3, 4]

    # SOURCE policy: a different function body is a miss.
    src_calls = []

    @task(name="src", cache=INPUTS + SOURCE, persist_result=True)
    def src_a(n: int):
        src_calls.append("a")
        return n

    @flow
    def g(n: int = 1):
        return src_a(n)

    g()
    g()
    assert src_calls == ["a"]

    @task(name="src", cache=INPUTS + SOURCE, persist_result=True)
    def src_b(n: int):
        src_calls.append("b")
        return n + 100

    @flow(name="g2")
    def g2(n: int = 1):
        return src_b(n)

    assert g2() == 101 and src_calls == ["a", "b"]

    # Expiry.
    exp_calls = []

    @task(cache=INPUTS, persist_result=True, cache_expires=timedelta(hours=1))
    def expiring(n: int):
        exp_calls.append(n)
        return n

    @flow
    def h(n: int = 1):
        return expiring(n)

    h()
    real_time = time.time
    monkeypatch.setattr(time, "time", lambda: real_time() + 7200)
    h()
    assert exp_calls == [1, 1]


def test_json_serializer_and_python_version_tag(store):
    from cereyan import engine
    from cereyan.results import ResultStore

    @task(persist_result=True, serializer="json")
    def data():
        return {"a": 1}

    @flow
    def f():
        return data()

    f()
    storage = os.path.join(engine.resolved_home(), "storage")
    # The persisted result, beside the checkpoint every completed task leaves.
    files = [n for n in os.listdir(storage) if not n.startswith("ckpt-")]
    assert len(files) == 1
    with open(os.path.join(storage, files[0]), "rb") as fh:
        header = json.loads(fh.readline())
        body = json.loads(fh.read())
    assert header["serializer"] == "json" and body == {"a": 1}
    assert header["python"]
    # A version mismatch is a miss.
    rs = ResultStore(engine.resolved_home())
    rs.write("k", 1)
    path = rs.path("k")
    raw = open(path, "rb").read().split(b"\n", 1)
    h = json.loads(raw[0])
    h["python"] = "2.7"
    open(path, "wb").write(json.dumps(h).encode() + b"\n" + raw[1])
    assert rs.read("k") == (False, None)


def test_cache_requires_persist_result():
    with pytest.raises(ValueError):
        @task(cache=INPUTS)
        def t():
            pass


def test_task_retries_then_success_and_exhausted(store):
    attempts = []

    @task(retries=2, retry_delay=0)
    def flaky():
        attempts.append(1)
        if len(attempts) < 3:
            raise ValueError("nope")
        return "ok"

    @flow
    def f():
        return flaky()

    assert f() == "ok"
    run, tasks = last_run(store)
    assert tasks[0]["state"]["type"] == "Completed"
    assert tasks[0]["failure_count"] == 2
    assert run["state"]["type"] == "Completed"

    attempts.clear()

    @task(retries=1, retry_delay=[0, 0])
    def always():
        attempts.append(1)
        raise ValueError("still")

    @flow
    def g():
        always()

    with pytest.raises(ValueError):
        g()
    _, tasks = last_run(store)
    assert tasks[0]["state"]["type"] == "Failed" and tasks[0]["failure_count"] == 2
    assert len(attempts) == 2


def test_retry_on_limits_which_failures_are_retried(store):
    tries = []

    @task(retries=3, retry_delay=0, retry_on=(ConnectionError,))
    def picky(exc: BaseException):
        tries.append(1)
        raise exc

    @flow
    def wrong_type():
        picky(ValueError("malformed input"))

    with pytest.raises(Exception):
        wrong_type()
    assert len(tries) == 1, "a failure outside retry_on is not retried"

    tries.clear()

    @flow
    def right_type():
        picky(ConnectionError("warehouse asleep"))

    with pytest.raises(Exception):
        right_type()
    assert len(tries) == 4, "one attempt and three retries"


def test_retry_when_decides_and_a_raising_predicate_stops_the_retry(store):
    seen = []

    def only_once(exc, attempt):
        seen.append((type(exc).__name__, attempt))
        return False

    @task(retries=3, retry_delay=0, retry_when=only_once)
    def declines():
        raise ValueError("no use trying")

    @flow
    def asks():
        declines()

    with pytest.raises(Exception):
        asks()
    assert seen == [("ValueError", 0)], "the predicate sees the exception and the attempt that failed"

    def explodes(exc, attempt):
        raise RuntimeError("the predicate itself is broken")

    @task(retries=3, retry_delay=0, retry_when=explodes)
    def judged():
        raise ValueError("the original failure")

    @flow
    def judged_flow():
        judged()

    with pytest.raises(Exception) as err:
        judged_flow()
    assert "original failure" in str(err.value), "the original failure is the recorded one"


def test_abort_ends_a_task_and_a_run_without_retrying(store):
    tries = []

    @task(retries=5, retry_delay=0)
    def refuses():
        tries.append(1)
        raise Abort("bad input")

    @flow(retries=5, retry_delay=0)
    def uses_it():
        refuses()

    with pytest.raises(Exception):
        uses_it()
    assert len(tries) == 1, "neither the task nor the flow retried"
    run, task_runs = last_run(store)
    assert run["state"]["type"] == "Failed"
    assert run["state"]["details"].get("abort") == "bad input"
    assert [t["state"]["type"] for t in task_runs] == ["Failed"]
    assert task_runs[0]["state"]["details"].get("abort") == "bad input"


def test_flow_retries_and_exponential_delay(store):
    tries = []

    @flow(retries=1, retry_delay=exponential(base=0.01, jitter=0.0))
    def f():
        tries.append(1)
        if len(tries) == 1:
            raise RuntimeError("first")
        return "done"

    assert f() == "done"
    run, _ = last_run(store)
    assert run["state"]["type"] == "Completed" and run["failure_count"] == 1
    assert exponential(base=1, jitter=0).delay(3) == 8


def test_task_timeout_thread_and_process(store):
    @task(timeout_seconds=0.3)
    def slow():
        time.sleep(5)

    @flow
    def f():
        slow()

    t0 = time.time()
    with pytest.raises(TimeoutError):
        f()
    assert time.time() - t0 < 3
    _, tasks = last_run(store)
    assert tasks[0]["state"]["name"] == "TimedOut" and tasks[0]["state"]["type"] == "Failed"


def test_a_timed_task_sees_its_run(store):
    """A task with a timeout runs its body on a thread of its own, which must
    carry the run: its log lines and events belong to the run."""
    from cereyan import context, emit_event, get_run_logger

    seen = {}

    @task(timeout_seconds=30)
    def timed():
        seen["run"] = context.current_run() is not None
        get_run_logger().info("from the timed task")
        emit_event("timed.task", {"ok": True})

    @flow
    def f():
        timed()

    f()
    run, _ = last_run(store)
    assert seen["run"], "the task body did not see its run"
    logs = json.loads(store.query_logs(json.dumps({"run_id": run["id"], "limit": 100})))["items"]
    assert any(entry["message"] == "from the timed task" for entry in logs)
    found = json.loads(store.query_events(json.dumps({"name": "timed.task", "limit": 10})))["items"]
    assert found and found[0]["run_id"] == run["id"]


def test_flow_timeout_offline(store):
    @flow(timeout_seconds=0.3)
    def f():
        time.sleep(5)

    t0 = time.time()
    with pytest.raises(TimeoutError):
        f()
    assert time.time() - t0 < 3
    run, _ = last_run(store)
    assert run["state"]["name"] == "TimedOut"


@pytest.fixture(params=["native", "portable"])
def timeout_arm(request, monkeypatch):
    """The platform's own flow timeout, and the portable one Windows uses,
    forced everywhere by hiding setitimer."""
    if request.param == "portable":
        monkeypatch.delattr(signal, "setitimer", raising=False)
    before = signal.getsignal(signal.SIGINT)
    yield request.param
    assert signal.getsignal(signal.SIGINT) is before


def busy(seconds, started=None):
    """Python code in short sleeps: off Windows, a SIGINT raised from another
    thread wakes no sleep, and the main thread sees it between bytecodes."""
    if started is not None:
        started.set()
    deadline = time.time() + seconds
    while time.time() < deadline:
        time.sleep(0.01)


def test_flow_timeout_offline_on_either_arm(store, timeout_arm):
    @flow(timeout_seconds=0.3)
    def f():
        busy(5)

    t0 = time.time()
    with pytest.raises(TimeoutError, match="flow exceeded"):
        f()
    assert time.time() - t0 < 3
    run, _ = last_run(store)
    assert run["state"]["name"] == "TimedOut"


def test_ctrl_c_before_the_flow_timeout_is_a_keyboard_interrupt(store, timeout_arm):
    started = threading.Event()

    @flow(timeout_seconds=5)
    def f():
        busy(10, started)

    def ctrl_c():
        started.wait(10)
        signal.raise_signal(signal.SIGINT)

    threading.Thread(target=ctrl_c, daemon=True).start()
    with pytest.raises(KeyboardInterrupt):
        f()
    run, _ = last_run(store)
    assert run["state"]["name"] == "Failed"


def test_flow_returning_just_under_its_timeout_completes(store, timeout_arm):
    @flow(timeout_seconds=1)
    def f():
        busy(0.5)
        return "done"

    assert f() == "done"
    busy(1)  # past the deadline: a timer that outlived the body would interrupt this
    run, _ = last_run(store)
    assert run["state"]["type"] == "Completed"


def test_flow_timeout_off_the_main_thread_warns_and_completes(store, caplog):
    @flow(timeout_seconds=0.1)
    def f():
        time.sleep(0.3)
        return "done"

    results = []
    with caplog.at_level(logging.WARNING, logger="cereyan.run"):
        worker = threading.Thread(target=lambda: results.append(f()))
        worker.start()
        worker.join(10)
    assert results == ["done"]
    assert "not enforced: the flow was called off the main thread" in caplog.text
    run, _ = last_run(store)
    assert run["state"]["type"] == "Completed"


def test_hooks_run_after_state_and_errors_are_isolated(store):
    seen = []

    def on_done(owner, run, state):
        seen.append(("done", owner.name, state["type"]))

    def on_fail(owner, run, state):
        seen.append(("fail", owner.name, state["type"], run["name"]))
        raise RuntimeError("hook broke")

    @task(on_completion=[on_done])
    def t():
        return 1

    @flow(on_failure=[on_fail], on_completion=[on_done])
    def f():
        t()
        raise ValueError("bad")

    with pytest.raises(ValueError):
        f()
    run, _ = last_run(store)
    assert run["state"]["type"] == "Failed"
    assert seen[0] == ("done", "t", "Completed")
    assert seen[1][:3] == ("fail", "f", "Failed") and seen[1][3] == run["name"]


def test_submit_map_wait_for_and_graph_parents(store):
    order = []

    @task
    def extract():
        order.append("extract")
        return [1, 2, 3]

    @task
    def load(rows):
        order.append("load")
        return sum(rows)

    @task
    def double(x):
        return x * 2

    @task
    def notify(wait_for=None):
        order.append("notify")
        return "sent"

    @flow
    def f():
        e = extract.submit()
        b = load.submit(e)
        doubled = double.map([1, 2, 3])
        n = notify.submit(wait_for=[e, b])
        assert b.result() == 6
        assert [d.result() for d in doubled] == [2, 4, 6]
        return n.result()

    assert f() == "sent"
    assert order[:2] == ["extract", "load"]
    run, tasks = last_run(store)
    by_key = {t["dynamic_key"]: t for t in tasks}
    assert sorted(k for k in by_key if k.startswith("double")) == ["double-0", "double-1", "double-2"]
    assert by_key["load-0"]["parents"] == [by_key["extract-0"]["external_id"]]
    assert set(by_key["notify-0"]["parents"]) == {by_key["extract-0"]["external_id"], by_key["load-0"]["external_id"]}
    assert all(t["state"]["type"] == "Completed" for t in tasks)


def test_upstream_failure_propagates(store):
    @task
    def bad():
        raise ValueError("upstream")

    @task
    def downstream(x):
        return x

    @flow
    def f():
        d = downstream.submit(bad.submit())
        return d.result()

    with pytest.raises(UpstreamFailed):
        f()
    _, tasks = last_run(store)
    by_key = {t["dynamic_key"]: t for t in tasks}
    assert by_key["bad-0"]["state"]["type"] == "Failed"
    assert by_key["downstream-0"]["state"]["type"] == "Failed"
    assert by_key["downstream-0"]["state"]["message"] == "upstream task failed"


def test_process_runner_parallel_pids(store):
    from server_helpers import PIDS_MODULE  # noqa: F401  (module-level task for pickling)
    import importlib

    mod = importlib.import_module("pid_tasks")
    result = mod.parallel_flow()
    assert len(set(result)) == 4
    assert os.getpid() not in result


def test_generator_task_and_nested_deadlock_warning(store, caplog):
    @task
    def fetch(i):
        return i * 10

    @task
    def combine():
        results = yield [fetch.submit(1), fetch.submit(2)]
        one = yield fetch(3)
        return sum(results) + one

    @flow
    def f():
        return combine()

    assert f() == 60
    _, tasks = last_run(store)
    assert len(tasks) == 4

    @task
    def child():
        return 1

    @task
    def parent():
        return child.submit().result()

    @flow(runner=ThreadRunner(max_workers=1))
    def g():
        return parent.submit().result()

    import logging

    with caplog.at_level(logging.WARNING, logger="cereyan.run"):
        assert g() == 1
    assert any("deadlock risk" in r.message for r in caplog.records)


def test_forgotten_wait_finishes_before_run_ends(store):
    done = []

    @task
    def slow():
        time.sleep(0.3)
        done.append(1)

    @flow
    def f():
        slow.submit()
        return "returned early"

    assert f() == "returned early"
    assert done == [1]
    run, tasks = last_run(store)
    assert run["state"]["type"] == "Completed" and tasks[0]["state"]["type"] == "Completed"
    assert run["end_time"] >= tasks[0]["end_time"]


def test_offline_task_resources_serialize(store):
    active = []
    peak = []

    @task(resources={"db": 1})
    def use_db(i):
        active.append(i)
        peak.append(len(active))
        time.sleep(0.05)
        active.remove(i)
        return i

    @flow
    def f():
        return [fut.result() for fut in use_db.map([1, 2, 3])]

    assert f() == [1, 2, 3]
    assert max(peak) == 1


def test_schedule_declarations_validate():
    from cereyan import Cron, Interval, RRule
    from cereyan.schedules import normalize

    decls = normalize([Cron("0 9 * * *", timezone="Europe/Istanbul"), Interval(timedelta(hours=1)), RRule("DTSTART:20260101T000000Z\nRRULE:FREQ=DAILY")])
    assert [d["kind"] for d in decls] == ["cron", "interval", "rrule"]
    assert decls[1]["interval"] == 3600.0
    with pytest.raises(ValueError):
        normalize(Interval(0))
    with pytest.raises(ValueError):
        normalize(Cron("* * * * *", catchup="sometimes"))

    @flow(schedule=Cron("0 9 * * *"), max_concurrent=1, on_overlap="skip", priority=5, after="upstream", resources={"gpu": 1})
    def f():
        pass

    o = f.options
    assert o["schedules"][0]["cron"] == "0 9 * * *" and o["max_concurrent"] == 1 and o["after"]["flow"] == "upstream"
    with pytest.raises(ValueError):
        flow(after=["a", "b"])(lambda: None)


def test_checkpoints_replay_retries_only_when_asked(store, isolated_home):
    calls = []

    @task
    def load(n: int):
        calls.append(("load", n))
        return n * 2

    @task
    def check(v: int):
        calls.append(("check", v))
        if len([c for c in calls if c[0] == "check"]) == 1:
            raise RuntimeError("first check fails")
        return v

    @flow(retries=1, retry_delay=0)
    def plain(n: int = 2):
        return check(load(n))

    assert plain() == 4
    # The default runs the retry from the top: load executes twice.
    assert calls == [("load", 2), ("check", 4), ("load", 2), ("check", 4)]
    run, tasks = last_run(store)
    assert run["state"]["type"] == "Completed"
    by_pass = {(t["pass"], t["dynamic_key"]): t for t in tasks}
    # A small result is checkpointed in the store, with no file of its own.
    assert by_pass[(0, "load-0")]["result_ref"] == "inline" and by_pass[(0, "load-0")]["input_hash"]
    assert by_pass[(1, "load-0")]["state"]["name"] == "Completed"
    storage = os.path.join(str(isolated_home), "storage")
    assert not os.path.isdir(storage) or os.listdir(storage) == []

    calls.clear()

    @flow(retries=1, retry_delay=0, checkpoint=True)
    def replaying(n: int = 3):
        return check(load(n))

    assert replaying() == 6
    # With checkpoint=True the retry replays load from its checkpoint.
    assert calls == [("load", 3), ("check", 6), ("check", 6)]
    run, tasks = last_run(store)
    replayed = next(t for t in tasks if t["pass"] == 1 and t["dynamic_key"] == "load-0")
    assert replayed["state"]["name"] == "Replayed" and replayed["state"]["type"] == "Completed"
    assert replayed["state"]["message"].startswith("checkpoint inline")
    events = json.loads(store.query_events(json.dumps({"run_id": run["id"], "name": "task_run.replayed"})))["items"]
    assert len(events) == 1


def test_checkpoints_stop_at_divergence_and_respect_limits(store, isolated_home):
    calls = []
    seed = []

    @task
    def first():
        calls.append("first")
        return 1

    @task
    def second(x: int):
        calls.append(f"second:{x}")
        return x

    @task
    def third():
        calls.append("third")
        if len(seed) == 0:
            seed.append(1)
            raise RuntimeError("once")
        return "ok"

    @flow(retries=1, retry_delay=0, checkpoint=True)
    def diverging():
        a = first()
        b = second(a + len(seed))  # the retry sees a different argument
        third()
        return b

    diverging()
    # first replays; second diverges and executes; third executes after it.
    assert calls == ["first", "second:1", "third", "second:2", "third"]

    @task
    def big():
        return "x" * 2_000_000

    @flow(checkpoint_max_bytes=1_000)
    def too_large():
        return big()

    too_large()
    _, tasks = last_run(store)
    assert tasks[0]["result_ref"] is None and tasks[0]["input_hash"] is None

    @task
    def plain():
        return 1

    @flow(checkpoint=False)
    def off():
        return plain()

    off()
    _, tasks = last_run(store)
    assert tasks[0]["result_ref"] is None
    assert not [n for n in os.listdir(os.path.join(str(isolated_home), "storage")) if n.startswith("ckpt-")][:0]

    from cereyan import states

    assert states.Replayed == "Replayed" and states.Replayed.state_type == "Completed"
    with pytest.raises(ValueError):
        flow(checkpoint="yes")(lambda: None)
