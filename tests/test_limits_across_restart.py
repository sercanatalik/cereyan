"""Declared limits hold across a server restart: an adopted run keeps its
flow's concurrency slot and resources, and runs requeued at startup keep their
needs, their priority and their place in line."""

from __future__ import annotations

import os
import time

import pytest

from server_helpers import ServerProcess, free_port, kill

LANE = '''
import os
import time
from cereyan import App

app = App("lane")

def _wait(gate: str, seconds: float) -> None:
    end = time.time() + seconds
    while not os.path.exists(gate) and time.time() < end:
        time.sleep(0.05)

@app.flow(max_concurrent=1, on_overlap="skip")
def stream(gate: str, seconds: float = 120.0):
    _wait(gate, seconds)

@app.flow(max_concurrent=1)
def account(gate: str, seconds: float = 120.0):
    _wait(gate, seconds)

@app.flow
def blocker(gate: str, seconds: float = 120.0):
    _wait(gate, seconds)

@app.flow
def normal(gate: str = "", seconds: float = 0.0):
    _wait(gate, seconds)

@app.flow(priority=5)
def urgent():
    pass

@app.flow(resources={"db": 1})
def uses_db(gate: str, seconds: float = 120.0):
    _wait(gate, seconds)
'''


class Lane:
    """A served directory whose server can be restarted with its engines left running."""

    def __init__(self, home, directory, **kwargs):
        self.home, self.directory, self.kwargs = home, directory, kwargs
        self.pids: set[int] = set()
        # The same port after a restart, so engines left running find the server again.
        self.port = free_port()
        self.srv = self._start()

    def _start(self) -> ServerProcess:
        from cereyan import engine

        engine.close_store()
        return ServerProcess(str(self.home), str(self.directory), port=self.port, **self.kwargs)

    def restart(self) -> ServerProcess:
        self.pids |= set(self.srv.engine_pids())
        self.srv.stop(kill_engines=False)
        self.srv = self._start()
        return self.srv

    def close(self) -> None:
        self.pids |= set(self.srv.engine_pids())
        self.srv.stop()
        for pid in self.pids:
            kill(pid)


@pytest.fixture
def lane(isolated_home, tmp_path):
    d = tmp_path / "lane"
    d.mkdir()
    (d / "lane.py").write_text(LANE)
    (d / "cereyan.toml").write_text("[resources]\ndb = 1\n")
    lanes: list[Lane] = []

    def make(**kwargs) -> Lane:
        lanes.append(Lane(isolated_home, d, **kwargs))
        return lanes[-1]

    yield make
    for item in lanes:
        item.close()


def state_of(srv, run_id: int) -> str:
    return srv.client.get_run(run_id)["state"]["type"]


def running(srv, run_id: int, timeout: float = 30.0) -> dict:
    return srv.wait_run(run_id, until=lambda r: r["state"]["type"] == "Running", timeout=timeout)


def slot(srv, name: str) -> dict | None:
    return srv.client._request("GET", "/api/settings")["resources"].get(name)


def open_gate(path) -> None:
    open(path, "w").close()


def test_an_adopted_run_keeps_its_slot_and_the_overlap_policy(lane, tmp_path):
    ln = lane(max_engines=4)
    gate = str(tmp_path / "gate-stream")
    first = ln.srv.client.run("stream", gate=gate)["id"]
    running(ln.srv, first)
    srv = ln.restart()
    assert state_of(srv, first) == "Running"
    assert slot(srv, "flow:lane/stream") == {"total": 1.0, "used": 1.0}
    skipped = srv.client.run("stream", gate=gate)["id"]
    assert srv.wait_run(skipped, until=lambda r: r["state"]["name"] == "Skipped")["state"]["message"] == (
        "previous run still active"
    )
    open_gate(gate)
    assert srv.wait_run(first)["state"]["type"] == "Completed"
    # The run reads Completed a moment before the server gives its slot back.
    deadline = time.time() + 10
    while slot(srv, "flow:lane/stream")["used"] != 0.0 and time.time() < deadline:
        time.sleep(0.05)
    assert slot(srv, "flow:lane/stream")["used"] == 0.0
    os.remove(gate)
    after = srv.client.run("stream", gate=gate)["id"]
    running(srv, after)
    open_gate(gate)


def test_a_backlog_of_a_one_at_a_time_flow_runs_one_at_a_time_after_a_restart(lane, tmp_path):
    ln = lane(max_engines=4)
    gates = [str(tmp_path / f"gate-{i}") for i in range(4)]
    ids = [ln.srv.client.run("account", gate=g)["id"] for g in gates]
    running(ln.srv, ids[0])
    srv = ln.restart()
    done = 0
    deadline = time.time() + 90
    while done < 4 and time.time() < deadline:
        states = [state_of(srv, i) for i in ids]
        assert states.count("Running") <= 1, states
        assert slot(srv, "flow:lane/account")["used"] <= 1.0
        for i, s in enumerate(states):
            # Let whichever one is running finish, after seeing it alone for a moment.
            if s == "Running" and not os.path.exists(gates[i]):
                time.sleep(1.0)
                assert [state_of(srv, j) for j in ids].count("Running") <= 1
                open_gate(gates[i])
        done = states.count("Completed")
        time.sleep(0.2)
    assert [state_of(srv, i) for i in ids] == ["Completed"] * 4


def test_a_waiting_run_of_a_skip_flow_stays_queued_after_a_restart(lane, tmp_path):
    ln = lane(max_engines=1)
    block, gate = str(tmp_path / "gate-block"), str(tmp_path / "gate-stream")
    blocker = ln.srv.client.run("blocker", gate=block)["id"]
    running(ln.srv, blocker)
    # Admitted (its slot is free) and waiting for the one processor.
    waiting = ln.srv.client.run("stream", gate=gate)["id"]
    time.sleep(1.0)
    assert state_of(ln.srv, waiting) == "Scheduled"
    srv = ln.restart()
    time.sleep(2.0)
    assert state_of(srv, waiting) == "Scheduled", "not skipped by the restart"
    open_gate(block)
    running(srv, waiting)
    open_gate(gate)


def test_priority_and_due_order_survive_a_restart(lane, tmp_path):
    ln = lane(max_engines=1)
    block = str(tmp_path / "gate-block")
    blocker = ln.srv.client.run("blocker", gate=block)["id"]
    running(ln.srv, blocker)
    older = ln.srv.client.run("normal")["id"]
    time.sleep(0.2)
    newer = ln.srv.client.run("normal")["id"]
    high = ln.srv.client.run("urgent")["id"]
    srv = ln.restart()
    time.sleep(1.0)
    open_gate(block)
    started = {i: srv.wait_run(i, timeout=60)["start_time"] for i in (older, newer, high)}
    assert started[high] < started[older] < started[newer], started


def test_an_adopted_run_keeps_its_declared_resource(lane, tmp_path):
    ln = lane(max_engines=4)
    gates = [str(tmp_path / "gate-a"), str(tmp_path / "gate-b")]
    first = ln.srv.client.run("uses_db", gate=gates[0])["id"]
    running(ln.srv, first)
    srv = ln.restart()
    assert slot(srv, "db") == {"total": 1.0, "used": 1.0}
    second = srv.client.run("uses_db", gate=gates[1])["id"]
    time.sleep(2.0)
    assert state_of(srv, second) != "Running", "db is held by the adopted run"
    open_gate(gates[0])
    running(srv, second)
    open_gate(gates[1])
