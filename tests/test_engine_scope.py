"""Project-scoped engines: with `engine_scope = "project"` one engine serves
every module of its directory, importing each before its first run, and a
module that does not import fails its own runs and no others."""

from __future__ import annotations

from server_helpers import ServerProcess

FLOW = '''
from cereyan import App

app = App("{project}")

@app.flow
def {name}():
    import os
    return os.getpid()
'''

BROKEN = '''
from cereyan import App

app = App("broken")

raise RuntimeError("this module does not import")

@app.flow
def never():
    pass
'''


def start(isolated_home, d, *extra) -> ServerProcess:
    from cereyan import engine

    engine.close_store()
    return ServerProcess(str(isolated_home), str(d), max_engines=4, extra=list(extra))


def write(d, names: list[str]) -> None:
    for i, name in enumerate(names):
        (d / f"{name}.py").write_text(FLOW.format(project=f"p{i}", name=name))


def run_each_in_turn(srv, names) -> list[dict]:
    done = []
    for i, name in enumerate(names):
        run_id = srv.client.run(name, project=f"p{i}")["id"]
        done.append(srv.wait_run(run_id, timeout=60))
    return done


def local_engines(srv) -> list[dict]:
    return [e for e in srv.client._request("GET", "/api/engines")["engines"] if e["host"] == "server"]


def test_one_engine_serves_every_module_of_the_project(isolated_home, tmp_path):
    d = tmp_path / "lane"
    d.mkdir()
    names = [f"m{i}" for i in range(9)]
    write(d, names)
    srv = start(isolated_home, d, "--engine-scope", "project")
    try:
        runs = run_each_in_turn(srv, names)
        assert [r["state"]["type"] for r in runs] == ["Completed"] * 9
        engines = local_engines(srv)
        assert len(engines) == 1, engines
        assert engines[0]["module"] == "*"
        assert engines[0]["runs_done"] == 9
        # The default warm engines count the project once.
        assert srv.client._request("GET", "/api/settings")["warm_engines"] == 4
    finally:
        srv.stop()


def test_a_module_that_does_not_import_fails_only_its_runs(isolated_home, tmp_path):
    d = tmp_path / "mixed"
    d.mkdir()
    write(d, ["good"])
    srv = start(isolated_home, d, "--engine-scope", "project")
    try:
        # Served while it imported; broken afterwards, as an edit would leave it.
        first = srv.wait_run(srv.client.run("good", project="p0")["id"], timeout=60)
        assert first["state"]["type"] == "Completed"
        (d / "bad.py").write_text(FLOW.format(project="pb", name="bad"))
        srv.stop()
        srv = start(isolated_home, d, "--engine-scope", "project")
        (d / "bad.py").write_text(BROKEN)
        failed = srv.wait_run(srv.client.run("bad", project="pb")["id"], timeout=60)
        assert failed["state"]["type"] == "Failed"
        assert "does not import" in (failed["state"].get("message") or ""), failed["state"]
        good = srv.wait_run(srv.client.run("good", project="p0")["id"], timeout=60)
        assert good["state"]["type"] == "Completed"
        assert good["engine_id"] == failed["engine_id"], "the engine kept serving after the failed import"
    finally:
        srv.stop()


def test_the_default_scope_is_the_project(isolated_home, tmp_path):
    d = tmp_path / "default"
    d.mkdir()
    names = [f"d{i}" for i in range(9)]
    write(d, names)
    srv = start(isolated_home, d)
    try:
        runs = run_each_in_turn(srv, names)
        assert [r["state"]["type"] for r in runs] == ["Completed"] * 9
        engines = local_engines(srv)
        assert len(engines) == 1 and engines[0]["module"] == "*", engines
        entries = srv.client._request("GET", "/api/settings/environment")["configuration"]
        [scope] = [e for e in entries if e["table"] == "server" and e["key"] == "engine_scope"]
        assert scope["value"] == "project" and scope["source"] == "default", scope
    finally:
        srv.stop()


def test_module_scope_from_cereyan_toml(isolated_home, tmp_path):
    d = tmp_path / "toml"
    d.mkdir()
    names = [f"t{i}" for i in range(3)]
    write(d, names)
    (d / "cereyan.toml").write_text('[server]\nengine_scope = "module"\n')
    srv = start(isolated_home, d)
    try:
        run_each_in_turn(srv, names)
        assert sorted(e["module"] for e in local_engines(srv)) == names
        entries = srv.client._request("GET", "/api/settings/environment")["configuration"]
        [scope] = [e for e in entries if e["table"] == "server" and e["key"] == "engine_scope"]
        assert scope["value"] == "module" and scope["source"] == "toml", scope
    finally:
        srv.stop()


def test_module_scope_keeps_an_engine_per_module(isolated_home, tmp_path):
    d = tmp_path / "plain"
    d.mkdir()
    names = [f"n{i}" for i in range(3)]
    write(d, names)
    srv = start(isolated_home, d, "--engine-scope", "module")
    try:
        runs = run_each_in_turn(srv, names)
        assert [r["state"]["type"] for r in runs] == ["Completed"] * 3
        assert sorted(e["module"] for e in local_engines(srv)) == names
    finally:
        srv.stop()
