"""What the server sends a page that reads it over a network: compressed
responses, a log read from its end, a summary of runs, flows by name, and the
tasks running in each busy processor."""

from __future__ import annotations

import gzip
import json
import time
import urllib.parse
import urllib.request

import pytest

from server_helpers import ServerProcess

PIPELINE = '''
import time
from cereyan import App, get_run_logger, task

app = App("reads")

@task
def step(i: int):
    return i

@task
def slow(seconds: float):
    time.sleep(seconds)

@app.flow
def chatty(n: int = 50):
    log = get_run_logger()
    for i in range(n):
        if i % 10 == 0:
            log.warning("warn %d", i)
        else:
            log.info("line %d", i)

@app.flow
def quick(n: int = 1):
    step(n)

@app.flow
def boom():
    raise ValueError("no")

@app.flow
def waits(seconds: float = 20.0):
    slow(seconds)
'''


@pytest.fixture
def srv(isolated_home, tmp_path):
    from cereyan import engine

    engine.close_store()
    d = tmp_path / "reads"
    d.mkdir()
    (d / "pipeline.py").write_text(PIPELINE)
    server = ServerProcess(str(isolated_home), str(d), max_engines=2)
    try:
        yield server
    finally:
        server.stop()


def fetch(srv, path, encoding=None):
    """(headers, raw body) of a GET, with `Accept-Encoding` as given."""
    headers = {"accept-encoding": encoding} if encoding else {}
    with urllib.request.urlopen(urllib.request.Request(srv.info["url"] + path, headers=headers), timeout=30) as r:
        return r.headers, r.read()


def test_a_list_of_runs_is_compressed_when_the_client_accepts_it(srv):
    for i in range(40):
        srv.wait_run(srv.client.run("quick", n=i)["id"])
    headers, plain = fetch(srv, "/api/runs?limit=500")
    assert headers.get("content-encoding") is None, "nothing accepted, nothing encoded"
    headers, packed = fetch(srv, "/api/runs?limit=500", "gzip")
    assert headers.get("content-encoding") == "gzip"
    assert json.loads(gzip.decompress(packed)) == json.loads(plain) or len(json.loads(gzip.decompress(packed))["items"]) == 40
    assert len(packed) < len(plain) / 5, (len(packed), len(plain))
    headers, _ = fetch(srv, "/api/runs?limit=500", "br, gzip")
    assert headers.get("content-encoding") == "br"


def test_the_ui_script_is_compressed(srv):
    import re

    _, page = fetch(srv, "/")
    scripts = re.findall(r'src="\./(assets/[^"]+\.js)"', page.decode())
    if not scripts:
        pytest.skip("no UI is embedded in this build")
    _, plain = fetch(srv, "/" + scripts[0])
    headers, packed = fetch(srv, "/" + scripts[0], "br")
    assert headers.get("content-encoding") == "br"
    assert len(packed) < len(plain) * 0.4, (len(packed), len(plain))
    assert "immutable" in headers.get("cache-control", "")


def test_the_event_stream_is_not_compressed_and_arrives_at_once(srv):
    request = urllib.request.Request(srv.info["url"] + "/api/stream", headers={"accept-encoding": "gzip, br"})
    with urllib.request.urlopen(request, timeout=30) as stream:
        assert stream.headers.get("content-encoding") is None
        assert stream.headers.get("content-type", "").startswith("text/event-stream")
        t0 = time.time()
        assert stream.readline().strip() == b"event: hello"
        run = srv.client.run("quick", n=1)
        seen = b""
        while b"run.updated" not in seen:
            seen += stream.readline()
        assert time.time() - t0 < 10
        srv.wait_run(run["id"])


def logs(srv, run_id, **query):
    params = urllib.parse.urlencode(query)
    return srv.client._request("GET", f"/api/runs/{run_id}/logs?{params}")


def test_a_log_is_read_from_its_end_with_its_total(srv):
    run = srv.client.run("chatty", n=50)
    srv.wait_run(run["id"])
    # The engine logs this line once the run is Completed, so it comes last and
    # can land after the state does.
    last_line = f"run {run['name']} completed"
    deadline = time.time() + 10
    while True:
        whole = logs(srv, run["id"], limit=1000)
        if whole["items"][-1]["message"] == last_line or time.time() > deadline:
            break
        time.sleep(0.05)
    assert whole["items"][-1]["message"] == last_line
    lines = [row["message"] for row in whole["items"]]
    assert whole["total"] == len(lines) >= 50
    # The tail: newest first, with a cursor to what came before.
    tail = logs(srv, run["id"], order="desc", limit=10)
    assert [row["message"] for row in tail["items"]] == lines[-10:][::-1]
    assert tail["total"] == len(lines) and tail["next_cursor"]
    older = logs(srv, run["id"], order="desc", limit=10, before=tail["next_cursor"])
    assert [row["message"] for row in older["items"]] == lines[-20:-10][::-1]
    assert "total" not in older, "counted when asked from an end, not on every page"
    # Only what is new since the last line held.
    last = whole["items"][-5]["id"]
    since = logs(srv, run["id"], after=last)
    assert [row["message"] for row in since["items"]] == lines[-4:]
    # The total follows the level and the search, not the cursors.
    warnings = logs(srv, run["id"], level="WARNING", order="desc", limit=2)
    assert warnings["total"] == 5 and len(warnings["items"]) == 2
    found = logs(srv, run["id"], search="line 4", limit=1000)
    assert found["total"] == len(found["items"]) == len([m for m in lines if "line 4" in m])
    # A read with no order is oldest first, as before.
    assert [row["message"] for row in logs(srv, run["id"], limit=3)["items"]] == lines[:3]


def test_a_summary_counts_every_run_in_its_range(srv):
    start = int(time.time() * 1_000_000) - 60_000_000
    for i in range(30):
        srv.client.run("quick", n=i)
    failed = [srv.client.run("boom") for _ in range(3)]
    for r in failed:
        srv.wait_run(r["id"])
    deadline = time.time() + 60
    while True:
        summary = srv.client._request("GET", f"/api/runs/summary?start_after={start}&bins=6")
        if summary["counts"].get("Completed") == 30 or time.time() > deadline:
            break
        time.sleep(0.1)
    assert summary["total"] == 33 and summary["counts"] == {"Completed": 30, "Failed": 3}
    assert len(summary["histogram"]) == 6
    assert sum(sum(b["counts"].values()) for b in summary["histogram"]) == 33
    assert [b["from"] for b in summary["histogram"]] == sorted(b["from"] for b in summary["histogram"])
    assert {r["id"] for r in summary["attention"]} == {r["id"] for r in failed}
    assert len(summary["completed"]) == 10 and summary["running"] == []
    # Small, whatever the number of runs behind it.
    assert len(json.dumps(summary["counts"])) < 100
    # A scope with nothing in it, and a range with nothing in it.
    other = srv.client._request("GET", f"/api/runs/summary?start_after={start}&project=nothing")
    assert other["total"] == 0 and other["counts"] == {} and other["attention"] == []
    later = srv.client._request("GET", f"/api/runs/summary?start_after={int(time.time() * 1e6) + 60_000_000}")
    assert later["total"] == 0
    # With no start, every run, in a range that begins at the earliest one.
    everything = srv.client._request("GET", "/api/runs/summary?bins=4")
    assert everything["total"] == 33 and start < everything["start"] <= int(time.time() * 1e6)
    assert sum(sum(b["counts"].values()) for b in everything["histogram"]) == 33


def test_flows_are_listed_by_name_alone(srv):
    names = srv.client._request("GET", "/api/flows/names")
    assert [f["name"] for f in names] == ["boom", "chatty", "quick", "waits"]
    assert all(set(f) == {"id", "project", "name", "group"} for f in names)
    assert {f["project"] for f in names} == {"reads"} and {f["group"] for f in names} == {"reads"}
    full = {f["id"]: f["name"] for f in srv.client._request("GET", "/api/flows")}
    assert {f["id"]: f["name"] for f in names} == full


def test_the_queue_names_the_tasks_a_busy_processor_is_running(srv):
    run = srv.client.run("waits", seconds=20.0)
    deadline = time.time() + 30
    busy = []
    while time.time() < deadline:
        queue = srv.client._request("GET", "/api/queue")
        busy = [e for e in queue["processors"]["items"] if e.get("run_id") == run["id"] and e.get("running_tasks")]
        if busy:
            break
        time.sleep(0.1)
    assert busy and busy[0]["running_tasks"] == ["slow-0"], queue["processors"]["items"]
    idle = [e for e in queue["processors"]["items"] if e.get("run_id") is None]
    assert all(e["running_tasks"] == [] for e in idle)
    srv.client.cancel(run["id"])
