"""A run is with one engine at a time, and a run its engine lets go of before
it ends is queued again or ended, never left without an owner.

The tests act as an engine over HTTP: they take a run and then ask for work
again without finishing it, as an engine does whose reports were refused.
"""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import pytest

from server_helpers import ServerProcess, is_alive, kill

LANE = '''
from cereyan import App

app = App("lane")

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
    # The stand-in engine asks for work by module, as a module-scoped engine does.
    srv = ServerProcess(str(isolated_home), str(d), max_engines=1, extra=["--engine-scope", "module"])
    try:
        yield srv
    finally:
        srv.stop()


class FakeEngine:
    """An engine in name only: a process that stays alive, and this test's HTTP calls."""

    def __init__(self, srv: ServerProcess):
        self.srv = srv
        flow = next(f for f in srv.client._request("GET", "/api/flows") if f["name"] == "quick")
        self.body = {"engine_id": "fake-engine", "source_dir": flow["source_dir"], "module": flow["module"]}
        self.proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
        self.body["pid"] = self.proc.pid

    def poll(self, wait_ms: int) -> dict:
        return self.srv.client._request("POST", "/api/engine/work", body={**self.body, "wait_ms": wait_ms})

    def take(self) -> dict:
        """Park in a long poll, create a run, and return the work item for it."""
        got: dict = {}
        t = threading.Thread(target=lambda: got.update(self.poll(20_000)), daemon=True)
        t.start()
        time.sleep(1.0)  # registered and parked: the server sees an idle engine for the module
        run = self.srv.client.run("quick")
        t.join(timeout=30)
        assert got.get("run"), f"the fake engine was not handed the run: {got}\n{self.srv.diagnostics()}"
        assert got["run"]["run_id"] == run["id"]
        return got["run"]

    def report(self, item: dict, state: str) -> int:
        """Report a state under the lease the work item came with; the HTTP status."""
        req = urllib.request.Request(
            f"{self.srv.info['url']}/api/runs/{item['run_id']}/transition",
            data=json.dumps({"type": state}).encode(),
            method="POST",
            headers={"content-type": "application/json", "x-cereyan-lease": str(item["lease"])},
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status
        except urllib.error.HTTPError as exc:
            self.refusal = exc.read().decode("utf-8", "replace")
            return exc.code

    def leave(self) -> None:
        """Exit, so the server stops counting this engine and starts its own."""
        kill(self.proc.pid)
        self.proc.wait(timeout=30)
        assert not is_alive(self.proc.pid)


def let_go(srv: ServerProcess) -> dict:
    return srv.client._request("GET", "/api/engines")["counters"]["runs_let_go"]


def test_a_run_let_go_before_it_started_runs_on_another_engine(lane, run_cli):
    fake = FakeEngine(lane)
    try:
        assert let_go(lane) == {"requeued": 0, "crashed": 0}
        item = fake.take()
        assert fake.report(item, "Pending") == 200
        # It gives up on the run and asks for work again.
        fake.poll(0)
    finally:
        fake.leave()
    done = lane.wait_run(item["run_id"], timeout=60)
    assert done["state"]["type"] == "Completed", done["state"]
    assert done["engine_id"] != "fake-engine"
    assert let_go(lane) == {"requeued": 1, "crashed": 0}
    log = lane.read_log()
    line = next((ln for ln in log.splitlines() if "let go by fake-engine" in ln), "")
    assert f"run {item['run_id']} (Pending)" in line and "queued again" in line, log
    metrics = lane.client._request_bytes("GET", "/api/metrics").decode()
    assert 'cereyan_runs_let_go_total{outcome="requeued"} 1' in metrics
    assert 'cereyan_runs_let_go_total{outcome="crashed"} 0' in metrics
    out = run_cli("engines", "ls")
    assert "runs let go by their engine: 1 queued again, 0 ended as a crash" in out.stdout


def test_a_running_run_let_go_ends_as_a_crash(lane):
    fake = FakeEngine(lane)
    try:
        item = fake.take()
        fake.report(item, "Pending")
        fake.report(item, "Running")
        fake.poll(0)
    finally:
        fake.leave()
    ended = lane.wait_run(item["run_id"], timeout=30)
    assert ended["state"]["type"] == "Crashed", ended["state"]
    assert "let go of the run" in (ended["state"]["message"] or "")
    assert let_go(lane) == {"requeued": 0, "crashed": 1}
    assert "ended as a crash" in lane.read_log()


def test_the_engine_that_let_go_cannot_report_any_more(lane):
    fake = FakeEngine(lane)
    try:
        item = fake.take()
        fake.report(item, "Pending")
        fake.poll(0)
    finally:
        fake.leave()
    lane.wait_run(item["run_id"], timeout=60)
    assert fake.report(item, "Running") == 409
    assert "stale lease" in fake.refusal
