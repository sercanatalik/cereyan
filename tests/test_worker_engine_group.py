"""A worker's engines lead a process group of their own, so stopping one stops
what its run started, and an engine that dies leaves nothing running."""

from __future__ import annotations

import subprocess
import sys
import time

import pytest

from cereyan import worker as worker_module
from server_helpers import is_alive, kill

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="process groups are Unix")


def engine_with_a_program() -> tuple[subprocess.Popen, int]:
    """A stand-in engine started as the worker starts one, with a `sleep` it
    started in the background as a run starts a program."""
    proc = subprocess.Popen(["sh", "-c", "sleep 600 & echo $!; wait"], stdout=subprocess.PIPE, text=True,
                            **worker_module._own_group())
    return proc, int(proc.stdout.readline())


def gone(pid: int, within: float = 2.0) -> bool:
    end = time.time() + within
    while time.time() < end:
        if not is_alive(pid):
            return True
        time.sleep(0.02)
    return False


@pytest.fixture
def worker(tmp_path):
    w = worker_module.Worker("http://127.0.0.1:9", str(tmp_path))
    yield w
    for proc in w.engines.values():
        kill(proc.pid)


def test_stopping_an_engine_stops_what_its_run_started(worker):
    proc, program = engine_with_a_program()
    worker.engines["e1"] = proc
    worker.stop_engine("e1", grace=2.0)
    assert proc.poll() is not None
    assert gone(program), "the program outlived its engine"


def test_an_engine_that_dies_leaves_nothing_running(worker):
    proc, program = engine_with_a_program()
    worker.engines["e1"] = proc
    kill(proc.pid)  # the engine alone, as the system kills one for memory
    proc.wait()
    assert is_alive(program)
    worker.reap()
    assert "e1" not in worker.engines
    assert gone(program)


def test_an_engine_that_exits_cleanly_leaves_its_processes_alone(worker):
    proc = subprocess.Popen(["sh", "-c", "sleep 600 & echo $!"], stdout=subprocess.PIPE, text=True,
                            **worker_module._own_group())
    program = int(proc.stdout.readline())
    worker.engines["e1"] = proc
    assert proc.wait() == 0
    worker.reap()
    try:
        assert is_alive(program), "a clean exit's leftovers are not signalled"
    finally:
        kill(program)


def test_an_engine_in_the_workers_own_group_is_signalled_alone(worker):
    # Started without a group of its own, as an older worker started engines.
    proc = subprocess.Popen(["sleep", "600"])
    worker.engines["e1"] = proc
    worker.stop_engine("e1", grace=2.0)
    assert proc.poll() is not None
    # The test is still running, so the worker's group was not signalled.
