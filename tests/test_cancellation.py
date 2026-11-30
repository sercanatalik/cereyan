"""A cancelled run does not keep executing, whichever moment of its hand-off to
an engine the cancel arrives in, and the server and the engine agree on when
the run is over."""

from __future__ import annotations

import os
import time

import pytest

from server_helpers import ServerProcess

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
    # It stops at a heartbeat (5 s) and takes the next run well before the body's end.
    lane.wait_run(c.run("quick")["id"], timeout=30)
    assert time.time() - started < body - 2, "the next run waited out the body"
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
