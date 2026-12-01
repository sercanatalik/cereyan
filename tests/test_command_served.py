"""cereyan.command in served runs: output streams to the run log, events reach
the server, and a cancel stops the program, from a flow or a task."""

from __future__ import annotations

import sys
import time

import pytest

from server_helpers import ServerProcess, is_alive

FLOWS = '''
import json, sys
from cereyan import App, command, task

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
