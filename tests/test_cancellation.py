"""A cancelled run does not keep executing, whichever moment of its hand-off to
an engine the cancel arrives in, and the server and the engine agree on when
the run is over."""

from __future__ import annotations

import os
import time

import pytest

from server_helpers import ServerProcess, free_port

LANE = '''
import time
from cereyan import App

app = App("lane")

@app.flow
def marked(marker: str, seconds: float = 8.0):
    # Writes its marker only if the body runs to the end.
    time.sleep(seconds)
    with open(marker, "w") as fh:
        fh.write("finished")

def note(flow, run, state):
    # Quiet for longer than a heartbeat (5 s), after the run is over.
    time.sleep(6.5)
    with open(run["parameters"]["marker"], "w") as fh:
        fh.write("noted")

@app.flow(on_completion=[note])
def hooked(marker: str):
    time.sleep(0.5)

@app.flow
def quick():
    return "quick"
'''


@pytest.fixture
def lane(isolated_home, tmp_path):
    from cereyan import engine

    engine.close_store()
    d = tmp_path / "lane"
    d.mkdir()
    (d / "lane.py").write_text(LANE)
    srv = ServerProcess(str(isolated_home), str(d), max_engines=1)
    try:
        yield srv
    finally:
        srv.stop()


def state_of(srv, run_id: int) -> str:
    return srv.client.get_run(run_id)["state"]["type"]


def test_a_cancel_during_hand_off_never_leaves_the_body_running(lane, tmp_path):
    c = lane.client
    lane.wait_run(c.run("quick")["id"])  # the engine is warm
    body = 8.0
    markers = []
    slow = []
    for i in range(50):
        marker = str(tmp_path / f"marker-{i}")
        markers.append(marker)
        run = c.run("marked", marker=marker, seconds=body)
        time.sleep((i % 25) * 0.002)  # 0 to 48 ms into the hand-off
        c._request("POST", "/api/runs/bulk", body={"filter": {"flow": "marked"}, "action": "cancel", "dry_run": False})
        lane.wait_run(run["id"], timeout=30, until=lambda r: r["state"]["type"] == "Cancelled")
        # The engine is free again: the next run does not wait out the cancelled body.
        started = time.time()
        lane.wait_run(c.run("quick")["id"], timeout=30)
        took = time.time() - started
        if took > body - 3:
            slow.append((i, round(took, 1)))
    assert slow == [], f"runs held up behind a cancelled body: {slow}"
    time.sleep(body + 1)  # long enough for any body left running to finish
    written = [m for m in markers if os.path.exists(m)]
    assert written == [], f"{len(written)} cancelled run(s) ran to the end"


def test_a_repeated_cancel_is_not_an_error(lane, tmp_path):
    c = lane.client
    run = c.run("marked", marker=str(tmp_path / "m"), seconds=20)
    lane.wait_run(run["id"], until=lambda r: r["state"]["type"] == "Running")
    first = c.cancel(run["id"])
    second = c.cancel(run["id"])
    assert first["state"]["type"] in ("Cancelling", "Cancelled")
    assert second["state"]["type"] in ("Cancelling", "Cancelled")
    assert lane.wait_run(run["id"], timeout=30)["state"]["type"] == "Cancelled"
    assert c.cancel(run["id"])["state"]["type"] == "Cancelled"


def quiet_run(srv, marker) -> dict:
    """A run that has reported nothing for long enough to be between heartbeats."""
    run = srv.client.run("marked", marker=str(marker), seconds=20)
    srv.wait_run(run["id"], until=lambda r: r["state"]["type"] == "Running")
    time.sleep(1.0)
    return run


def cancel_time(srv, run) -> float:
    started = time.time()
    srv.client.cancel(run["id"])
    srv.wait_run(run["id"], until=lambda r: r["state"]["type"] == "Cancelled")
    return time.time() - started


def test_a_quiet_run_hears_of_a_cancel_at_once(lane, tmp_path):
    # At a heartbeat it would take about 4 s, a second after the last one.
    took = [cancel_time(lane, quiet_run(lane, tmp_path / "m")) for _ in range(3)]
    assert max(took) < 2.5, took


def test_a_quiet_run_hears_of_a_cancel_after_a_server_restart(isolated_home, tmp_path):
    from cereyan import engine

    engine.close_store()
    d = tmp_path / "lane"
    d.mkdir()
    (d / "lane.py").write_text(LANE)
    port = free_port()
    srv = ServerProcess(str(isolated_home), str(d), port=port, max_engines=1)
    try:
        run = quiet_run(srv, tmp_path / "m")
        srv.stop(kill_engines=False)
        srv = ServerProcess(str(isolated_home), str(d), port=port, max_engines=1)
        assert state_of(srv, run["id"]) == "Running"
        time.sleep(5.5)  # the engine asks again within this long
        assert cancel_time(srv, run) < 2.5
    finally:
        srv.stop()


def test_a_completed_run_is_not_stopped_in_its_hooks(lane, tmp_path):
    marker = tmp_path / "marker"
    run = lane.client.run("hooked", marker=str(marker))
    assert lane.wait_run(run["id"])["state"]["type"] == "Completed"
    # The engine takes the next run once the hook has returned.
    lane.wait_run(lane.client.run("quick")["id"], timeout=30)
    assert marker.exists(), "the hook was interrupted"


def test_an_engine_stops_a_run_the_server_ended(lane, tmp_path):
    c = lane.client
    marker = str(tmp_path / "marker")
    body = 14.0
    run = c.run("marked", marker=marker, seconds=body)
    lane.wait_run(run["id"], until=lambda r: r["state"]["type"] == "Running")
    started = time.time()
    # Ended on the server directly: no cancel request ever reaches the engine.
    c._request("POST", f"/api/runs/{run['id']}/transition", body={"type": "Cancelled"})
    assert state_of(lane, run["id"]) == "Cancelled"
    [engine] = c._request("GET", "/api/engines")["engines"]
    assert engine["status"] != "idle", "the engine is still executing the body"
    assert engine["idle_secs"] is None
    # It stops at once and takes the next run.
    lane.wait_run(c.run("quick")["id"], timeout=30)
    assert time.time() - started < 3, "the next run waited for the body"
    time.sleep(max(0.0, body + 1 - (time.time() - started)))
    assert not os.path.exists(marker), "the body ran to the end after the run was Cancelled"


def test_a_timeout_reports_the_engines_and_the_line(lane, tmp_path):
    c = lane.client
    run = c.run("marked", marker=str(tmp_path / "m"), seconds=20)
    with pytest.raises(AssertionError) as err:
        lane.wait_run(run["id"], timeout=1.0, until=lambda r: r["state"]["type"] == "Completed")
    message = str(err.value)
    assert "engines: " in message and '"counters"' in message
    assert "queue: " in message and '"processors"' in message
    c.cancel(run["id"])
