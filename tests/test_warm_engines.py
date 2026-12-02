"""Processors and warm engines: engines wait warm for a processor instead of
being stopped, a flow can hold no processor, and a deep backlog of one module
starts no more engines than can run."""

from __future__ import annotations

import time

import pytest

from server_helpers import ServerProcess

FLOW = '''
import time
from cereyan import App

app = App("{project}")

@app.flow{decorator}
def {name}(seconds: float = 0.0):
    time.sleep(seconds)
'''


def start(isolated_home, d, **kwargs) -> ServerProcess:
    from cereyan import engine

    engine.close_store()
    return ServerProcess(str(isolated_home), str(d), **kwargs)


def write(d, names: list[str], free: set[str] = frozenset()) -> None:
    for i, name in enumerate(names):
        decorator = "(holds_processor=False)" if name in free else ""
        (d / f"{name}.py").write_text(FLOW.format(project=f"p{i}", name=name, decorator=decorator))


def engines(srv) -> dict:
    return srv.client._request("GET", "/api/engines")


def run(srv, names, name, **params) -> int:
    return srv.client.run(name, project=f"p{names.index(name)}", **params)["id"]


def test_a_lane_with_more_modules_than_processors_keeps_its_engines_warm(isolated_home, tmp_path):
    """The outage's shape: 9 modules, 4 processors, a stream watcher holding its run."""
    d = tmp_path / "lane"
    d.mkdir()
    names = [f"m{i}" for i in range(9)]
    write(d, names, free={"m0"})
    srv = start(isolated_home, d, max_engines=4, extra=["--engine-scope", "module"])
    try:
        settings = srv.client._request("GET", "/api/settings")
        if settings["warm_engines"] < 9:
            pytest.skip("fewer than 5 CPUs: the default cap is below 9 modules")
        stream = run(srv, names, "m0", seconds=600.0)
        srv.wait_run(stream, until=lambda r: r["state"]["type"] == "Running")
        ids = [run(srv, names, names[1 + i % 8]) for i in range(64)]
        runs = [srv.wait_run(i, timeout=120) for i in ids]
        assert all(r["state"]["type"] == "Completed" for r in runs)
        report = engines(srv)
        counters = report["counters"]
        assert counters["exited"]["evicted"] == 0 and counters["exited"]["yielded"] == 0, counters
        # One engine per module, not one per run (phase 2 started about 65 here).
        assert counters["spawned"] <= 9 + 2, counters
        assert len(report["engines"]) == 9
        [watcher] = [e for e in report["engines"] if e["module"] == "m0"]
        assert watcher["holds_processor"] is False and watcher["status"] == "running"
        srv.client.cancel(stream)
    finally:
        srv.stop()


def test_the_same_lane_on_the_default_scope_shares_a_few_engines(isolated_home, tmp_path):
    """The same lane with engines that serve the project: the watcher keeps one
    engine without a processor, and the four processors share the rest."""
    d = tmp_path / "lane"
    d.mkdir()
    names = [f"m{i}" for i in range(9)]
    write(d, names, free={"m0"})
    srv = start(isolated_home, d, max_engines=4)
    try:
        # One for the watcher, on top of the processors.
        assert srv.client._request("GET", "/api/settings")["warm_engines"] == 5
        stream = run(srv, names, "m0", seconds=600.0)
        srv.wait_run(stream, until=lambda r: r["state"]["type"] == "Running")
        ids = [run(srv, names, names[1 + i % 8]) for i in range(64)]
        runs = [srv.wait_run(i, timeout=120) for i in ids]
        assert all(r["state"]["type"] == "Completed" for r in runs)
        report = engines(srv)
        counters = report["counters"]
        assert counters["exited"]["evicted"] == 0, counters
        assert counters["spawned"] <= 5, counters
        assert all(e["module"] == "*" for e in report["engines"]), report["engines"]
        [watcher] = [e for e in report["engines"] if e["status"] == "running"]
        assert watcher["holds_processor"] is False
        srv.client.cancel(stream)
    finally:
        srv.stop()


def test_a_flow_that_holds_no_processor_runs_beside_another(isolated_home, tmp_path):
    d = tmp_path / "one"
    d.mkdir()
    names = ["stream", "report"]
    write(d, names, free={"stream"})
    srv = start(isolated_home, d, max_engines=1)
    try:
        stream = run(srv, names, "stream", seconds=600.0)
        srv.wait_run(stream, until=lambda r: r["state"]["type"] == "Running")
        report = srv.wait_run(run(srv, names, "report"), timeout=60)
        assert report["state"]["type"] == "Completed", "it did not wait for the stream"
        assert srv.client.get_run(stream)["state"]["type"] == "Running"
        srv.client.cancel(stream)
    finally:
        srv.stop()


def test_a_deep_backlog_of_one_module_starts_no_more_engines_than_can_run(isolated_home, tmp_path):
    d = tmp_path / "deep"
    d.mkdir()
    names = ["etl", "other"]
    write(d, names)
    srv = start(isolated_home, d, max_engines=2, extra=["--warm-engines", "8"])
    try:
        ids = [run(srv, names, "etl", seconds=0.2) for _ in range(30)]
        time.sleep(1.5)
        assert len([e for e in engines(srv)["engines"] if e["module"] == "etl"]) <= 2
        assert all(srv.wait_run(i, timeout=60)["state"]["type"] == "Completed" for i in ids)
        assert engines(srv)["counters"]["spawned"] <= 2
    finally:
        srv.stop()
