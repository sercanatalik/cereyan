"""What the server reports about its engine pool and late runs, and the CLI
commands that act on them: GET /api/engines, the metrics, the sizing warning,
`cereyan engines ls`, `cereyan runs cancel` and `cereyan runs ls --late`."""

from __future__ import annotations

import json
import sys
import time
import urllib.request

import pytest

from server_helpers import ServerProcess

FLOW = '''
import time
from cereyan import App

app = App("{project}")

@app.flow
def {name}(seconds: float = 0.0):
    time.sleep(seconds)
'''

# One engine, held by `blocker`; `tick` fires every second and cannot start,
# so its runs turn Late 15 s after they are due.
BACKLOG = '''
import time
from cereyan import App, Interval

app = App("lane")

@app.flow
def blocker(seconds: float = 120.0):
    time.sleep(seconds)

@app.flow(schedule=Interval(1))
def tick():
    pass
'''


def start(isolated_home, d, **kwargs) -> ServerProcess:
    from cereyan import engine

    engine.close_store()
    return ServerProcess(str(isolated_home), str(d), **kwargs)


def write_modules(d, n: int) -> list[str]:
    names = [f"m{i}" for i in range(n)]
    for i, name in enumerate(names):
        (d / f"{name}.py").write_text(FLOW.format(project=f"p{i}", name=name))
    return names


def metrics(srv) -> str:
    with urllib.request.urlopen(srv.info["url"] + "/api/metrics", timeout=10) as r:
        return r.read().decode()


def metric(text: str, line_start: str) -> float:
    for line in text.splitlines():
        if line.startswith(line_start + " "):
            return float(line.split()[-1])
    raise AssertionError(f"{line_start} not in metrics")


@pytest.fixture
def lane(isolated_home, tmp_path):
    d = tmp_path / "lane"
    d.mkdir()
    names = write_modules(d, 2)
    # Module scope: each engine is listed with the module it serves.
    srv = start(isolated_home, d, max_engines=2, extra=["--engine-scope", "module"])
    try:
        yield srv, names
    finally:
        srv.stop()


def test_engines_are_listed_with_their_state_and_counters(lane, run_cli):
    srv, _ = lane
    srv.wait_run(srv.client.run("m0", project="p0")["id"])
    report = srv.client._request("GET", "/api/engines")
    [e] = [e for e in report["engines"] if e["module"] == "m0"]
    assert e["status"] == "idle" and e["host"] == "server" and e["polled"] is True
    assert e["runs_done"] == 1 and e["idle_secs"] is not None and e["exit_reason"] is None
    assert report["counters"]["spawned"] >= 1
    assert set(report["counters"]["exited"]) >= {"evicted", "max_runs", "yielded"}
    assert isinstance(report["retiring"], list)
    # The same fields reach GET /api/server.
    assert {"status", "host", "idle_secs"} <= set(srv.client.server()["engines"][0])

    result = run_cli("engines", "ls", home=srv.home)
    assert result.returncode == 0, result.stderr
    header, *rows = result.stdout.splitlines()
    assert header.split()[:3] == ["ID", "MODULE", "STATUS"]
    assert any(" m0 " in f" {row} " and "idle" in row for row in rows), result.stdout
    as_json = run_cli("engines", "ls", "--json", home=srv.home)
    assert json.loads(as_json.stdout)["engines"][0]["id"] == report["engines"][0]["id"]


def test_engines_ls_needs_a_server(run_cli):
    result = run_cli("engines", "ls")
    assert result.returncode == 3 and "needs a running server" in result.stderr


def test_metrics_report_the_pool(lane):
    srv, _ = lane
    srv.wait_run(srv.client.run("m0", project="p0")["id"])
    text = metrics(srv)
    assert metric(text, "cereyan_engine_spawns_total") >= 1
    assert metric(text, 'cereyan_engine_exits_total{reason="evicted"}') >= 0
    assert metric(text, "cereyan_engines_retiring") >= 0
    assert metric(text, "cereyan_runs_late") == 0
    assert metric(text, "cereyan_runs_late_oldest_seconds") == 0
    if sys.platform.startswith(("linux", "darwin")):
        assert metric(text, "cereyan_engines_resident_bytes") > 1_000_000
    else:
        # Not readable here: the gauge is left out rather than reported as zero.
        assert "cereyan_engines_resident_bytes" not in text


def test_the_server_warns_when_modules_outnumber_engines(isolated_home, tmp_path):
    d = tmp_path / "many"
    d.mkdir()
    write_modules(d, 3)
    # Warm engines default to one per module, so only a smaller setting warns.
    srv = start(isolated_home, d, max_engines=1, extra=["--warm-engines", "2", "--engine-scope", "module"])
    try:
        assert "3 flow modules share 2 warm engine(s)" in srv.read_log()
    finally:
        srv.stop()


def test_no_warning_when_every_module_has_an_engine(isolated_home, tmp_path):
    d = tmp_path / "few"
    d.mkdir()
    write_modules(d, 2)
    srv = start(isolated_home, d, max_engines=2)
    try:
        assert "flow modules share" not in srv.read_log()
    finally:
        srv.stop()


def test_runs_are_cancelled_by_id_and_exact_name(lane, run_cli):
    srv, _ = lane
    later = srv.client.run("m0", project="p0", delay=3600)
    named = srv.client.run("m1", project="p1", delay=3600, name="nightly-copy")
    done = srv.wait_run(srv.client.run("m0", project="p0")["id"])
    result = run_cli("runs", "cancel", str(later["id"]), "nightly-copy", home=srv.home)
    assert result.returncode == 0, result.stdout + result.stderr
    assert srv.client.get_run(later["id"])["state"]["type"] == "Cancelled"
    assert srv.client.get_run(named["id"])["state"]["type"] == "Cancelled"
    assert result.stdout.count("cancelled") == 2

    # A finished run, an unknown name, and a name that only partly matches.
    result = run_cli("runs", "cancel", str(done["id"]), "no-such-run", "nightly", home=srv.home)
    assert result.returncode == 1
    assert "already Completed" in result.stdout
    assert result.stdout.count("no run has this name") == 2, result.stdout


def test_two_runs_with_one_name_are_not_guessed_between(lane, run_cli):
    srv, _ = lane
    a = srv.client.run("m0", project="p0", delay=3600, name="twin")
    b = srv.client.run("m1", project="p1", delay=3600, name="twin")
    result = run_cli("runs", "cancel", "twin", home=srv.home)
    assert result.returncode == 1 and "2 runs have this name" in result.stdout
    for run in (a, b):
        assert srv.client.get_run(run["id"])["state"]["type"] == "Scheduled"


def test_cancel_arguments_are_checked(run_cli):
    assert run_cli("runs", "cancel").returncode == 3
    both = run_cli("runs", "cancel", "1", "--late")
    assert both.returncode == 3 and "not both" in both.stderr
    assert run_cli("runs", "cancel", "1", "--dry-run").returncode == 3


def test_a_late_backlog_is_listed_and_cancelled(isolated_home, tmp_path, run_cli):
    d = tmp_path / "backlog"
    d.mkdir()
    (d / "lane.py").write_text(BACKLOG)
    srv = start(isolated_home, d, max_engines=1)
    try:
        blocker = srv.client.run("blocker", project="lane")["id"]
        srv.wait_run(blocker, until=lambda r: r["state"]["type"] == "Running")
        # Runs of `tick` queue behind the blocker and turn Late 15 s after they are due.
        deadline = time.time() + 60
        while time.time() < deadline:
            late = srv.client.runs(state_name="Late", limit=50)["items"]
            if len(late) >= 3:
                break
            time.sleep(1)
        assert len(late) >= 3, "no late backlog formed"
        assert metric(metrics(srv), "cereyan_runs_late") >= 3
        assert metric(metrics(srv), "cereyan_runs_late_oldest_seconds") >= 0

        listed = run_cli("runs", "ls", "--late", "--json", home=srv.home)
        assert listed.returncode == 0, listed.stderr
        assert {r["state"]["name"] for r in json.loads(listed.stdout)} == {"Late"}
        table = run_cli("runs", "ls", "--late", home=srv.home)
        assert "START/DUE" in table.stdout.splitlines()[0]

        dry = run_cli("runs", "cancel", "--late", "--flow", "tick", "--dry-run", "--json", home=srv.home)
        assert dry.returncode == 0, dry.stderr
        would = json.loads(dry.stdout)["runs"]
        assert would >= 3
        assert srv.client.runs(state_name="Late", limit=1)["items"], "a dry run cancels nothing"

        done = run_cli("runs", "cancel", "--late", "--flow", "tick", "--json", home=srv.home)
        assert done.returncode == 0, done.stderr
        assert json.loads(done.stdout)["runs"] >= would
        # Runs that turned Late a moment later may remain; none of the earlier ones.
        remaining = {r["id"] for r in srv.client.runs(state_name="Late", limit=500)["items"]}
        assert not remaining & {r["id"] for r in late}
        assert srv.client.get_run(blocker)["state"]["type"] == "Running", "only late runs were cancelled"
        # Let a few more turn Late, then list them with no server, from the store.
        deadline = time.time() + 30
        while not srv.client.runs(state_name="Late", limit=1)["items"] and time.time() < deadline:
            time.sleep(1)
    finally:
        srv.stop()
    from cereyan import engine

    engine.close_store()
    offline = run_cli("runs", "ls", "--late", "--json", "--limit", "500")
    assert offline.returncode == 0, offline.stderr
    offline_runs = json.loads(offline.stdout)
    assert offline_runs and {r["state"]["name"] for r in offline_runs} == {"Late"}
    everything = json.loads(run_cli("runs", "ls", "--json", "--limit", "500").stdout)
    assert "Cancelled" in {r["state"]["name"] for r in everything}, "the filter, not the data, narrows it"


def test_a_scheduled_run_shows_when_it_is_due(lane, run_cli):
    srv, _ = lane
    run = srv.client.run("m0", project="p0", delay=7200)
    due = run["scheduled_time"]
    from datetime import datetime, timezone

    shown = datetime.fromtimestamp(due / 1_000_000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    table = run_cli("runs", "ls", home=srv.home)
    [row] = [line for line in table.stdout.splitlines() if run["name"] in line]
    assert shown in row, table.stdout
