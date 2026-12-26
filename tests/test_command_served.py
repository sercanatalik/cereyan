"""cereyan.command in served runs: output streams to the run log, events reach
the server, and a cancel stops the program, from a flow or a task."""

from __future__ import annotations

import subprocess
import sys
import time

import pytest

from server_helpers import ServerProcess, is_alive, kill

FLOWS = '''
import json, os, subprocess, sys, time
from cereyan import App, command, get_run_logger, task

app = App("cmd")
PY = sys.executable


@app.flow
def slow_printer():
    return command.run([PY, "-c", "import time\\nprint('first', flush=True)\\ntime.sleep(4)\\nprint('second', flush=True)"]).output


@app.flow
def alerts():
    code = "import json\\nfor i in range(3): print(json.dumps({'kind': 'move', 'n': i}))"
    return command.run([PY, "-c", code], events="lane.{kind}").events


STUBBORN = ("import os, signal, time\\n"
            "signal.signal(signal.SIGTERM, signal.SIG_IGN)\\n"
            "open(%r, 'w').write(str(os.getpid()))\\n"
            "time.sleep(600)")


@app.flow
def resists(path: str):
    command.run([PY, "-c", STUBBORN % path], grace=1)


@task(timeout_seconds=600)
def stubborn_task(path: str):
    command.run([PY, "-c", STUBBORN % path], grace=1)


@app.flow
def resists_in_a_task(path: str):
    stubborn_task(path)


# Starts a program of its own that writes its pid and, given "deaf", ignores SIGTERM.
LEAF = ("import os, signal, sys, time\\n"
        "if sys.argv[2] == 'deaf': signal.signal(signal.SIGTERM, signal.SIG_IGN)\\n"
        "open(sys.argv[1] + '.new', 'w').write(str(os.getpid()))\\n"
        "os.rename(sys.argv[1] + '.new', sys.argv[1])\\n"
        "time.sleep(600)")
TREE = "import subprocess, sys\\nsubprocess.run([sys.executable, '-c', *sys.argv[1:]])"


def tree(path, how="hears"):
    return [PY, "-c", TREE, LEAF, path, how]


@task(timeout_seconds=600)
def tree_task(path: str):
    command.run(tree(path), grace=1)


@app.flow(resources={"writer": 1})
def writer(path: str, way: str):
    if way == "subprocess":
        subprocess.run(tree(path))
    elif way == "command":
        command.run(tree(path), grace=1)
    elif way == "task":
        tree_task(path)
    elif way == "deaf":
        subprocess.run(tree(path, "deaf"))
    elif way == "swallowed":
        try:
            subprocess.run(tree(path))
        except KeyboardInterrupt:
            pass


@app.flow(resources={"writer": 1})
def next_writer(path: str):
    """Whether the program of the run before is still running."""
    pid = open(path).read()
    stat = subprocess.run(["ps", "-o", "stat=", "-p", pid], capture_output=True, text=True).stdout.strip()
    get_run_logger().info("alive" if stat and not stat.startswith("Z") else "gone")


@app.flow
def leaves_a_helper(path: str, own_session: bool = False, wait: bool = False):
    subprocess.Popen([PY, "-c", LEAF, path, "hears"], start_new_session=own_session)
    while wait or not os.path.exists(path):
        time.sleep(0.02)
'''


@pytest.fixture
def srv(isolated_home, tmp_path):
    from cereyan import engine

    engine.close_store()
    d = tmp_path / "proj"
    d.mkdir()
    (d / "flows.py").write_text(FLOWS)
    # Long enough that only the helper can have stopped the program.
    (d / "cereyan.toml").write_text("[server]\ncancel_grace_secs = 30\n")
    s = ServerProcess(str(isolated_home), str(d))
    yield s
    s.stop()


def pid_in(path, within=30.0) -> int:
    end = time.time() + within
    while time.time() < end:
        if path.exists() and path.read_text().strip():
            return int(path.read_text())
        time.sleep(0.05)
    raise AssertionError("the program never started")


def test_output_reaches_the_run_log_while_the_program_runs(srv):
    run_id = srv.client.run("slow_printer", project="cmd")["id"]
    seen_running = False
    end = time.time() + 30
    while time.time() < end:
        lines = [entry["message"] for entry in srv.client.logs(run_id)["items"]]
        if "first" in lines:
            seen_running = srv.client.get_run(run_id)["state"]["type"] == "Running"
            break
        time.sleep(0.1)
    assert seen_running, "the first line was not in the log before the program ended"
    done = srv.wait_run(run_id, timeout=30)
    assert done["state"]["type"] == "Completed"


def test_events_reach_the_server(srv):
    run_id = srv.client.run("alerts", project="cmd")["id"]
    assert srv.wait_run(run_id, timeout=30)["state"]["type"] == "Completed"
    recorded = [e for e in srv.client.events("lane.move", limit=10) if e.get("run_id") == run_id]
    assert sorted(e["payload"]["n"] for e in recorded) == [0, 1, 2]


@pytest.mark.skipif(sys.platform == "win32", reason="no SIGTERM to ignore on Windows")
@pytest.mark.parametrize("flow", ["resists", "resists_in_a_task"])
def test_a_cancel_stops_a_program_that_ignores_sigterm(srv, tmp_path, flow):
    path = tmp_path / f"{flow}.pid"
    run_id = srv.client.run(flow, project="cmd", path=str(path))["id"]
    program = pid_in(path)
    started = time.time()
    srv.client.cancel(run_id)
    done = srv.wait_run(run_id, timeout=25)
    assert done["state"]["type"] == "Cancelled", done["state"]
    assert time.time() - started < 25, "the server's escalation, not the helper, ended it"
    if flow == "resists":
        # The flow body stops the program before the run ends.
        assert not is_alive(program)
    else:
        # A timed task runs on its own thread, which the cancel does not wait
        # for: its program is stopped within the grace (1 s) of the run ending.
        end = time.time() + 5
        while is_alive(program) and time.time() < end:
            time.sleep(0.05)
        assert not is_alive(program)


def runs(pid: int) -> bool:
    """`is_alive`, but not for a program that ended and whose parent, the engine,
    has not asked after it since."""
    stat = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return bool(stat) and not stat.startswith("Z")


def said(srv, run_id) -> list[str]:
    return [entry["message"] for entry in srv.client.logs(run_id)["items"]]


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no process groups to search")
@pytest.mark.parametrize("way", ["subprocess", "command", "task", "deaf", "swallowed"])
def test_a_cancelled_run_is_over_only_once_all_it_started_is(srv, tmp_path, way):
    path = tmp_path / "leaf.pid"
    run_id = srv.client.run("writer", project="cmd", path=str(path), way=way)["id"]
    leaf = pid_in(path)
    try:
        after = srv.client.run("next_writer", project="cmd", path=str(path))["id"]
        srv.client.cancel(run_id)
        done = srv.wait_run(run_id, timeout=25)
        assert done["state"]["type"] == "Cancelled", done["state"]
        assert srv.wait_run(after)["state"]["type"] == "Completed"
        assert "gone" in said(srv, after), said(srv, after)
        assert not is_alive(leaf)
    finally:
        if is_alive(leaf):
            kill(leaf)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no process groups to search")
def test_a_cancel_spares_helpers_that_are_not_the_runs(srv, tmp_path):
    """One left by an earlier run of the same engine that completed, and one the
    cancelled run started in a session of its own."""
    earlier, own, mine = tmp_path / "earlier", tmp_path / "own", tmp_path / "mine"
    helpers = []
    try:
        first = srv.client.run("leaves_a_helper", project="cmd", path=str(earlier))["id"]
        engine = srv.wait_run(first)["engine_pid"]
        helpers.append(pid_in(earlier))
        for path, own_session in ((own, True), (mine, False)):
            run_id = srv.client.run("leaves_a_helper", project="cmd", path=str(path), own_session=own_session, wait=True)["id"]
            helpers.append(pid_in(path))
            srv.client.cancel(run_id)
            done = srv.wait_run(run_id, timeout=25)
            assert done["state"]["type"] == "Cancelled" and done["engine_pid"] == engine, done
        assert [runs(pid) for pid in helpers] == [True, True, False]
    finally:
        for pid in helpers:
            if is_alive(pid):
                kill(pid)
