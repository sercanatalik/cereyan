"""How a run's task runs, results and log lines reach the store: an offline run
buffers them and writes reports, a small result is checkpointed in the store,
and the engine does not announce each task in the log."""

import json
import logging
import os
import subprocess
import sys
import textwrap

from cereyan import artifacts, flow, get_run_logger, task
from cereyan.results import INLINE_MAX, _hash_inputs, inline_ref


def last_run(store):
    run = json.loads(store.list_runs())["items"][0]
    return run, json.loads(store.task_runs(run["id"]))


def storage_files(home) -> list[str]:
    path = os.path.join(str(home), "storage")
    return sorted(os.listdir(path)) if os.path.isdir(path) else []


def test_everything_is_stored_when_the_flow_returns(store):
    @task
    def step(i: int):
        get_run_logger().info("step %d", i)
        return i

    @flow
    def many(n: int = 700):
        return sum(step(i) for i in range(n))

    assert many() == sum(range(700))
    run, tasks = last_run(store)
    assert run["state"]["type"] == "Completed"
    # More task runs than one buffer holds: every one arrived, with its states.
    assert len(tasks) == 700
    assert all(t["state"]["type"] == "Completed" for t in tasks)
    assert run["task_counts"] == {"Completed": 700}
    logs = json.loads(store.query_logs(json.dumps({"run_id": run["id"], "limit": 1000})))["items"]
    lines = [row["message"] for row in logs if row["message"].startswith("step ")]
    assert lines == [f"step {i}" for i in range(700)]
    # A line logged inside a task belongs to that task run.
    ids = {t["id"] for t in tasks}
    assert all(row["task_run_id"] in ids for row in logs if row["message"].startswith("step "))
    events = json.loads(store.query_events(json.dumps({"run_id": run["id"], "name": "task_run.completed", "limit": 1000})))
    assert len(events["items"]) == 700


def test_a_failed_task_and_its_lines_are_stored(store):
    @task
    def breaks():
        get_run_logger().warning("about to break")
        raise ValueError("no")

    @flow
    def failing():
        breaks()

    try:
        failing()
    except ValueError:
        pass
    run, tasks = last_run(store)
    assert run["state"]["type"] == "Failed"
    assert [t["state"]["type"] for t in tasks] == ["Failed"]
    logs = json.loads(store.query_logs(json.dumps({"run_id": run["id"]})))["items"]
    assert any(row["message"] == "about to break" and row["task_run_id"] == tasks[0]["id"] for row in logs)
    failed = json.loads(store.query_events(json.dumps({"run_id": run["id"], "name": "task_run.failed"})))["items"]
    assert len(failed) == 1


def test_an_artifact_attaches_to_the_task_that_made_it(store):
    @task
    def report():
        artifacts.create_markdown("# done", key="summary")
        return 1

    @flow
    def with_artifact():
        return report()

    with_artifact()
    run, tasks = last_run(store)
    made = json.loads(store.artifacts(run["id"]))
    assert len(made) == 1 and made[0]["task_run_id"] == tasks[0]["id"]


ONCE_SCRIPT = textwrap.dedent(
    """
    import os
    from cereyan import flow, task

    @task(once=True)
    def pay():
        os._exit(7)  # the process dies inside the call

    @task
    def before():
        return 1

    @flow
    def checkout():
        before()
        pay()

    checkout()
    """
)


def test_a_once_task_is_shown_started_when_the_process_dies_inside_it(isolated_home, tmp_path):
    script = tmp_path / "once.py"
    script.write_text(ONCE_SCRIPT)
    env = dict(os.environ, CEREYAN_HOME=str(isolated_home))
    proc = subprocess.run([sys.executable, str(script)], env=env, capture_output=True, text=True)
    assert proc.returncode == 7, proc.stderr
    from cereyan import engine

    store = engine.get_store()
    run, tasks = last_run(store)
    by_name = {t["name"]: t for t in tasks}
    # What was buffered before the once call reached the store with it.
    assert by_name["before"]["state"]["type"] == "Completed"
    assert by_name["pay"]["state"]["type"] == "Running"


def test_a_small_result_is_checkpointed_in_the_store_and_replayed(store, isolated_home):
    calls = []

    @task
    def load(n: int):
        calls.append("load")
        return {"rows": n}

    @task
    def flaky(value: dict):
        calls.append("flaky")
        if calls.count("flaky") == 1:
            raise RuntimeError("first time")
        return value["rows"]

    @flow(retries=1, retry_delay=0, checkpoint=True)
    def small(n: int = 3):
        return flaky(load(n))

    assert small() == 3
    assert calls == ["load", "flaky", "flaky"], "load was replayed, not run again"
    assert storage_files(isolated_home) == [], "a small result writes no file"
    run, tasks = last_run(store)
    first = next(t for t in tasks if t["pass"] == 0 and t["name"] == "load")
    # A task run that is shown says a result is kept, without carrying it.
    assert first["result_ref"] == "inline" and first["input_hash"]
    assert first["state"]["details"]["checkpoint"]["result_ref"] == "inline"
    replayed = next(t for t in tasks if t["pass"] == 1 and t["name"] == "load")
    assert replayed["state"]["name"] == "Replayed"


def test_a_large_result_is_checkpointed_in_a_file_and_replayed(store, isolated_home):
    calls = []

    @task
    def load():
        calls.append("load")
        return "x" * (INLINE_MAX * 4)

    @task
    def flaky(value: str):
        calls.append("flaky")
        if calls.count("flaky") == 1:
            raise RuntimeError("first time")
        return len(value)

    @flow(retries=1, retry_delay=0, checkpoint=True)
    def large():
        return flaky(load())

    assert large() == INLINE_MAX * 4
    assert calls == ["load", "flaky", "flaky"]
    files = storage_files(isolated_home)
    assert len(files) == 1 and files[0].startswith("ckpt-")
    run, tasks = last_run(store)
    first = next(t for t in tasks if t["pass"] == 0 and t["name"] == "load")
    assert first["result_ref"] == files[0]


def test_a_result_above_the_limit_is_not_checkpointed(store, isolated_home):
    @task
    def big():
        return "x" * 5_000

    @flow(checkpoint_max_bytes=1_000)
    def limited():
        return len(big())

    assert limited() == 5_000
    run, tasks = last_run(store)
    assert tasks[0]["result_ref"] is None
    assert storage_files(isolated_home) == []


def test_a_persisted_result_is_stored_once(store, isolated_home):
    calls = []

    @task(persist_result=True)
    def load():
        calls.append("load")
        return "y" * (INLINE_MAX * 4)

    @task
    def flaky(value: str):
        calls.append("flaky")
        if calls.count("flaky") == 1:
            raise RuntimeError("first time")
        return len(value)

    @flow(retries=1, retry_delay=0, checkpoint=True)
    def persisted():
        return flaky(load())

    assert persisted() == INLINE_MAX * 4
    assert calls == ["load", "flaky", "flaky"], "the replay read the persisted file"
    files = storage_files(isolated_home)
    assert len(files) == 1 and not files[0].startswith("ckpt-"), files


def test_an_inline_reference_from_another_python_is_a_miss(store):
    from cereyan.results import ResultStore, encode
    from cereyan.engine.runner import resolved_home

    ref = inline_ref(encode({"a": 1}))
    results = ResultStore(resolved_home())
    assert results.read(ref) == (True, {"a": 1})
    _, _python, rest = ref.split(":", 2)
    assert results.read(f"inline:0.0:{rest}") == (False, None)
    assert results.read("inline:garbage") == (False, None)


class Opaque:
    """Two of these print alike and are not alike."""

    def __init__(self, value):
        self.value = value

    def __repr__(self):
        return "<Opaque>"


def test_input_hashes_tell_inputs_apart_and_agree_on_equal_ones():
    assert _hash_inputs({"a": 1, "b": [1, 2]}) == _hash_inputs({"b": [1, 2], "a": 1})
    assert _hash_inputs({"s": {"x", "y", "z"}}) == _hash_inputs({"s": {"z", "y", "x"}})
    assert _hash_inputs({"b": b"abc"}) == _hash_inputs({"b": b"abc"})
    assert _hash_inputs({"b": b"abc"}) != _hash_inputs({"b": b"abd"})
    assert _hash_inputs({"b": b"abc"}) != _hash_inputs({"b": "abc"})
    # Same repr, different state: no longer one hash.
    assert _hash_inputs({"o": Opaque(1)}) != _hash_inputs({"o": Opaque(2)})
    assert _hash_inputs({"o": Opaque(1)}) == _hash_inputs({"o": Opaque(1)})


HASH_SCRIPT = "from cereyan.results import _hash_inputs; print(_hash_inputs({'s': {'a', 'b', 'c'}, 'n': 1, 'b': b'xyz'}))"


def test_input_hashes_are_the_same_in_another_process():
    out = [
        subprocess.run([sys.executable, "-c", HASH_SCRIPT], capture_output=True, text=True, check=True,
                       env=dict(os.environ, PYTHONHASHSEED=seed)).stdout.strip()
        for seed in ("1", "2")
    ]
    assert out[0] == out[1] and len(out[0]) == 64


def test_tasks_are_not_announced_in_the_log_by_default(store):
    @task
    def quiet(i: int):
        return i

    @flow
    def three():
        get_run_logger().info("mine")
        return [quiet(i) for i in range(3)]

    three()
    run, _ = last_run(store)
    logs = json.loads(store.query_logs(json.dumps({"run_id": run["id"]})))["items"]
    messages = [row["message"] for row in logs]
    assert "mine" in messages
    assert not any("started" in m or "completed" in m for m in messages if m.startswith("task ")), messages


def test_tasks_are_announced_at_debug(store):
    @task
    def loud(i: int):
        return i

    @flow
    def one():
        return loud(1)

    logger = logging.getLogger("cereyan")
    before = logger.level
    logger.setLevel(logging.DEBUG)
    try:
        one()
    finally:
        logger.setLevel(before)
    run, _ = last_run(store)
    logs = json.loads(store.query_logs(json.dumps({"run_id": run["id"]})))["items"]
    messages = [row["message"] for row in logs]
    assert any(m.startswith("task loud") and m.endswith("started") for m in messages), messages
    assert any(m.startswith("task loud") and m.endswith("completed") for m in messages), messages
