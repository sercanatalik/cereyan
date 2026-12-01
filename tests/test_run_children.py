"""What a run starts does not outlive its engine being stopped: a cancel or
timeout that escalates to signalling the engine reaches the programs its run
started, unless a program left the engine's group on purpose."""

from __future__ import annotations

import sys
import time

import pytest

from server_helpers import ServerProcess, is_alive, kill

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="process groups are Unix")

FLOWS = '''
import signal, subprocess, sys, time
from cereyan import App

app = App("children")

# A program that ignores SIGINT and SIGTERM: only a kill ends it.
RESISTANT = "trap '' INT TERM; echo $$ > {path}; exec sleep 600"


def hold(seconds):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    end = time.time() + seconds
    while time.time() < end:
        try:
            time.sleep(0.1)
        except BaseException:
            pass


@app.flow
def resists_cancel(path: str):
    subprocess.Popen(["sh", "-c", RESISTANT.format(path=path)])
    hold(60)


@app.flow(timeout_seconds=1)
def outlives_timeout(path: str):
    subprocess.Popen(["sh", "-c", "echo $$ > " + path + "; exec sleep 600"])
    hold(60)


@app.flow
def detaches(path: str):
    subprocess.Popen(["sh", "-c", "echo $$ > " + path + "; exec sleep 600"], start_new_session=True)
    hold(60)


@app.flow
def leaves_a_helper(path: str):
    subprocess.Popen(["sh", "-c", "echo $$ > " + path + "; exec sleep 600"])
    return "done"
'''


def program_pid(path, within=20.0) -> int:
    end = time.time() + within
    while time.time() < end:
        try:
            text = path.read_text().strip()
        except FileNotFoundError:
            text = ""
        if text:
            return int(text)
        time.sleep(0.05)
    raise AssertionError("the flow never started its program")


def gone(pid: int, within: float = 3.0) -> bool:
    end = time.time() + within
    while time.time() < end:
        if not is_alive(pid):
            return True
        time.sleep(0.05)
    return False


@pytest.fixture
def srv(isolated_home, tmp_path):
    from cereyan import engine

    engine.close_store()
    d = tmp_path / "proj"
    d.mkdir()
    (d / "flows.py").write_text(FLOWS)
    (d / "cereyan.toml").write_text("[server]\ncancel_grace_secs = 1\nengine_max_runs = 1\n")
    s = ServerProcess(str(isolated_home), str(d))
    yield s
    s.stop()


def run(srv, flow, path) -> int:
    return srv.client.run(flow, project="children", path=str(path))["id"]


def test_a_cancelled_run_leaves_no_program_running(srv, tmp_path):
    path = tmp_path / "cancel.pid"
    run_id = run(srv, "resists_cancel", path)
    program = program_pid(path)
    srv.client.cancel(run_id)
    done = srv.wait_run(run_id, timeout=30)
    assert done["state"]["type"] == "Cancelled"
    assert gone(program), "the program the run started outlived its engine"


def test_a_timed_out_run_leaves_no_program_running(srv, tmp_path):
    path = tmp_path / "timeout.pid"
    run_id = run(srv, "outlives_timeout", path)
    program = program_pid(path)
    done = srv.wait_run(run_id, timeout=30)
    assert done["state"]["name"] == "TimedOut", done["state"]
    assert gone(program, within=10.0)


def test_a_program_in_its_own_session_survives(srv, tmp_path):
    path = tmp_path / "detached.pid"
    run_id = run(srv, "detaches", path)
    program = program_pid(path)
    try:
        srv.client.cancel(run_id)
        assert srv.wait_run(run_id, timeout=30)["state"]["type"] == "Cancelled"
        time.sleep(0.5)
        assert is_alive(program), "a program that left the group is not signalled"
    finally:
        kill(program)


def test_a_completed_runs_helper_survives_its_engine_retiring(srv, tmp_path):
    path = tmp_path / "helper.pid"
    run_id = run(srv, "leaves_a_helper", path)
    program = program_pid(path)
    try:
        assert srv.wait_run(run_id, timeout=30)["state"]["type"] == "Completed"
        # engine_max_runs = 1: the engine retires after this run.
        time.sleep(1.0)
        assert is_alive(program), "a retiring engine does not signal what its runs left"
    finally:
        kill(program)
