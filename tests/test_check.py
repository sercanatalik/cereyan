"""M1.5 ``cereyan check``: import like serve, report findings, never touch the store."""

from __future__ import annotations

import json
import os

import pytest

CLEAN = '''
from datetime import date
from cereyan import App, flow, task, Cron, Interval

app = App("proj")

@task
def step():
    return 1

@app.flow(schedule=Cron("0 6 * * *", timezone="UTC"))
def nightly(day: date):
    step()

@app.flow(after="nightly", schedule=Interval(3600, timezone="Europe/Istanbul"))
def report(day: date):
    step()

@app.get("/api/ext/ping")
def ping():
    return {"ok": True}

@app.rule(on="run.failed")
def notify(event, run):
    pass
'''

BROKEN_IMPORT = '''
from cereyan import flow
raise RuntimeError("boom at import")
'''

UNKNOWN_UPSTREAM = '''
from cereyan import App
app = App("proj")

@app.flow(after="missing_upstream")
def etl():
    pass
'''

ROUTE_CONFLICT = '''
from cereyan import App
app = App("proj")

@app.get("/api/runs")
def runs():
    return []
'''

BAD_CRON = '''
from cereyan import App, Cron
app = App("proj")

@app.flow(schedule=Cron("0 99 * * *"))
def etl():
    pass
'''

GPU = '''
from cereyan import App
app = App("proj")

@app.flow(resources={"gpu": 1})
def train():
    pass
'''


def report_of(result):
    assert result.stdout.strip().startswith("{"), result.stdout + result.stderr
    return json.loads(result.stdout)


def test_clean_directory_exits_zero_and_leaves_no_store(run_cli, write_module, isolated_home):
    path = write_module("clean", CLEAN)
    result = run_cli("check", str(path.parent), "--now", "2026-09-20T00:00:00Z")
    assert result.returncode == 0, result.stderr
    assert "checked 1 module(s), 2 flow(s), 1 route(s), 1 rule(s), 2 schedule(s)" in result.stdout
    assert "0 error(s), 0 warning(s)" in result.stdout
    assert not os.path.exists(os.path.join(str(isolated_home), "db.sqlite"))
    assert not os.path.exists(os.path.join(str(isolated_home), "server.json"))

    result = run_cli("check", str(path.parent), "--json", "--now", "2026-09-20T00:00:00Z")
    report = report_of(result)
    assert result.returncode == 0 and report["ok"] is True
    assert report["modules"] == ["pipeline"] and report["rules"] == 1
    assert [r["path"] for r in report["routes"]] == ["/api/ext/ping"]
    flows = {f["name"]: f for f in report["flows"]}
    assert flows["nightly"]["schedules"][0]["next"] == [
        "2026-09-20T06:00:00+00:00", "2026-09-21T06:00:00+00:00", "2026-09-22T06:00:00+00:00",
    ]
    # The interval preview is rendered in the schedule's zone, or in UTC where
    # Python has no IANA database (Windows without the `tzdata` package).
    try:
        from zoneinfo import ZoneInfo

        ZoneInfo("Europe/Istanbul")
        offset = "+03:00"
    except Exception:
        offset = "+00:00"
    assert all(t.endswith(offset) for t in flows["report"]["schedules"][0]["next"])
    assert len(flows["report"]["schedules"][0]["next"]) == 3


def test_import_failure_names_the_module(run_cli, write_module):
    path = write_module("broken", BROKEN_IMPORT)
    result = run_cli("check", str(path.parent))
    assert result.returncode == 1
    assert "pipeline: import error: RuntimeError: boom at import" in result.stdout
    report = report_of(run_cli("check", str(path.parent), "--json"))
    assert report["ok"] is False and report["errors"] == 1
    finding = report["findings"][0]
    assert finding["kind"] == "import" and finding["module"] == "pipeline"
    assert "Traceback" in finding["detail"]
    assert report["modules"] == []


def test_upstream_route_and_schedule_errors(run_cli, write_module):
    result = run_cli("check", str(write_module("up", UNKNOWN_UPSTREAM).parent), "--json")
    report = report_of(result)
    assert result.returncode == 1
    assert [f["kind"] for f in report["findings"]] == ["upstream"]
    assert "'missing_upstream'" in report["findings"][0]["message"] and report["findings"][0]["flow"] == "proj/etl"

    result = run_cli("check", str(write_module("route", ROUTE_CONFLICT).parent), "--json")
    report = report_of(result)
    assert result.returncode == 1
    kinds = {f["kind"]: f for f in report["findings"]}
    assert "route" in kinds and "/api/runs" in kinds["route"]["message"]

    result = run_cli("check", str(write_module("cron", BAD_CRON).parent), "--json")
    report = report_of(result)
    assert result.returncode == 1
    errors = [f for f in report["findings"] if f["level"] == "error"]
    assert len(errors) == 1 and errors[0]["kind"] == "schedule" and "cron" in errors[0]["message"]


def test_resource_warning_and_strict(run_cli, write_module):
    directory = write_module("gpu", GPU).parent
    result = run_cli("check", str(directory), "--json")
    report = report_of(result)
    assert result.returncode == 0 and report["ok"] is True and report["warnings"] == 1
    assert report["findings"][0]["kind"] == "resource" and "'gpu'" in report["findings"][0]["message"]
    result = run_cli("check", str(directory), "--json", "--strict")
    assert result.returncode == 1 and report_of(result)["ok"] is False
    (directory / "cereyan.toml").write_text("[resources]\ngpu = 1\n")
    result = run_cli("check", str(directory), "--json", "--strict")
    assert result.returncode == 0 and report_of(result)["warnings"] == 0


def test_missing_directory_and_bad_now(run_cli, tmp_path):
    result = run_cli("check", str(tmp_path / "nope"))
    assert result.returncode == 3 and "is not a directory" in result.stderr
    (tmp_path / "empty").mkdir()
    result = run_cli("check", str(tmp_path / "empty"), "--now", "yesterday")
    assert result.returncode == 3 and "--now" in result.stderr


def test_check_directory_from_python(write_module, isolated_home, capsys):
    from cereyan.check import check_directory

    path = write_module("api", CLEAN)
    report = check_directory(str(path.parent), now="2026-09-20T00:00:00Z")
    assert report["ok"] is True and report["now"] == "2026-09-20T00:00:00+00:00"
    assert {f["name"] for f in report["flows"]} == {"nightly", "report"}
    assert capsys.readouterr().out == ""
    assert not os.path.exists(os.path.join(str(isolated_home), "db.sqlite"))


def test_templated_resource_covered_by_a_pattern_total(run_cli, write_module, tmp_path):
    d = tmp_path / "patterns"
    d.mkdir()
    (d / "pipeline.py").write_text(
        "from cereyan import App\napp = App('pat')\n"
        "@app.flow(resources={'api:{{ tenant }}': 1})\ndef call(tenant: str = 'a'):\n    return tenant\n"
        "@app.flow(resources={'lonely': 1})\ndef other():\n    return 1\n"
    )
    (d / "cereyan.toml").write_text('[resources]\n"api:*" = 2\n')
    result = run_cli("check", str(d), "--json")
    assert result.returncode == 0, result.stderr
    warnings = [f for f in json.loads(result.stdout)["findings"] if f["kind"] == "resource"]
    assert [w["message"] for w in warnings] == ["resource 'lonely' is not in [resources] of cereyan.toml"]


NESTED = '''
from cereyan import App

app = App("proj")

@app.flow
def financing():
    pass
'''


def _nested(tmp_path):
    root = tmp_path / "nested"
    (root / "flows" / "financing").mkdir(parents=True)
    (root / "flows" / "financing" / "app.py").write_text(NESTED)
    return root


def test_nested_flow_resolves_from_its_root(run_cli, tmp_path):
    report = report_of(run_cli("check", str(_nested(tmp_path)), "--json"))
    assert report["ok"] is True, report["findings"]
    assert not [x for x in report["findings"] if x["kind"] == "source"]


def test_a_module_that_does_not_resolve_from_its_source_dir(tmp_path, monkeypatch):
    import sys

    from cereyan import flows as flows_module
    from cereyan.check import check_directory, render

    # The pre-fix behaviour: the file's own folder as the import root.
    monkeypatch.setattr(flows_module, "_import_root", lambda file, module: os.path.dirname(file))
    root = _nested(tmp_path)
    try:
        report = check_directory(str(root))
    finally:
        sys.path.remove(str(root))
        for name in [m for m in sys.modules if m == "flows" or m.startswith("flows.")]:
            del sys.modules[name]
    source = [x for x in report["findings"] if x["kind"] == "source"]
    assert report["ok"] is False and len(source) == 1, report["findings"]
    assert source[0]["level"] == "error" and source[0]["flow"] == "proj/financing"
    assert "flows.financing.app is not found from" in source[0]["message"]
    assert str(root / "flows" / "financing") in source[0]["message"]
    assert "error: module flows.financing.app" in render(report)


def test_check_warns_about_agents_on_a_host_without_the_extra(tmp_path, monkeypatch):
    from cereyan import check, serve

    (tmp_path / "cereyan.toml").write_text('[agents]\nmcp_urls = ["self"]\n')
    (tmp_path / "pipeline.py").write_text("from cereyan import flow\n\n@flow\ndef f():\n    return 1\n")
    monkeypatch.setattr(serve, "host_features", lambda: {"pydantic_ai": None})
    report = check.check_directory(str(tmp_path))
    agents = [f for f in report["findings"] if f["kind"] == "agents"]
    assert agents and agents[0]["level"] == "warning" and "cereyan[pydantic-ai]" in agents[0]["message"]
    monkeypatch.setattr(serve, "host_features", lambda: {"pydantic_ai": "2.55.0"})
    report = check.check_directory(str(tmp_path))
    assert not [f for f in report["findings"] if f["kind"] == "agents"]


def _module(project: str, name: str) -> str:
    return f'''
from cereyan import App
app = App("{project}")

@app.flow
def {name}():
    pass
'''


def test_more_modules_than_engines_is_a_warning(run_cli, write_module):
    for i in range(3):
        directory = write_module("lane", _module(f"p{i}", f"f{i}"), filename=f"m{i}.py").parent
    # In module scope each module needs an engine of its own.
    (directory / "cereyan.toml").write_text('[server]\nwarm_engines = 2\nengine_scope = "module"\n')
    report = report_of(run_cli("check", str(directory), "--json"))
    engines = [f for f in report["findings"] if f["kind"] == "engines"]
    assert len(engines) == 1 and engines[0]["level"] == "warning"
    assert "3 flow modules share 2 warm engine(s)" in engines[0]["message"]


def test_enough_engines_and_isolated_flows_are_not_warned_about(run_cli, write_module):
    for i in range(3):
        directory = write_module("lane", _module(f"p{i}", f"f{i}"), filename=f"m{i}.py").parent
    # An isolated flow starts a fresh engine per run, so it does not count.
    write_module("lane", '''
from cereyan import App
app = App("iso")

@app.flow(isolated=True)
def once():
    pass
''', filename="m3.py")
    (directory / "cereyan.toml").write_text("[server]\nmax_engines = 3\n")
    report = report_of(run_cli("check", str(directory), "--json"))
    assert not [f for f in report["findings"] if f["kind"] == "engines"], report["findings"]


def test_the_default_warm_engines_cover_modules_up_to_twice_the_cpus(write_module, isolated_home, monkeypatch):
    from cereyan import check
    from cereyan.check import check_directory

    for i in range(9):
        directory = write_module("lane9", _module(f"q{i}", f"g{i}"), filename=f"m{i}.py").parent
    (directory / "cereyan.toml").write_text('[server]\nengine_scope = "module"\n')

    def engines_findings(cpus):
        monkeypatch.setattr(check, "_cpu_count", lambda: cpus)
        return [f for f in check_directory(str(directory))["findings"] if f["kind"] == "engines"]

    # 9 modules on 4 CPUs: the default is capped at 8.
    [warning] = engines_findings(4)
    assert "9 flow modules share 8 warm engine(s)" in warning["message"]
    assert "default warm engines" in warning["message"]
    # On 5 CPUs the cap is 10: every module keeps an engine, no warning.
    assert engines_findings(5) == []


def test_a_multi_module_project_on_defaults_is_not_warned_about(run_cli, write_module):
    from cereyan.check import _cpu_count

    if _cpu_count() < 2:
        pytest.skip("three modules exceed the default cap on one CPU")
    for i in range(3):
        directory = write_module("plain", _module(f"r{i}", f"h{i}"), filename=f"m{i}.py").parent
    report = report_of(run_cli("check", str(directory), "--json", "--strict"))
    assert not [f for f in report["findings"] if f["kind"] == "engines"], report["findings"]


def test_project_scope_counts_one_engine_per_directory(run_cli, write_module):
    for i in range(3):
        directory = write_module("shared", _module(f"s{i}", f"k{i}"), filename=f"m{i}.py").parent
    # Three modules on two warm engines is a warning in module scope, and
    # nothing to warn about when one engine serves the whole directory.
    (directory / "cereyan.toml").write_text('[server]\nwarm_engines = 2\nengine_scope = "project"\n')
    report = report_of(run_cli("check", str(directory), "--json", "--strict"))
    assert not [f for f in report["findings"] if f["kind"] in ("engines", "config")], report["findings"]


def test_an_unknown_engine_scope_is_an_error(run_cli, write_module):
    directory = write_module("badscope", _module("b0", "z0"), filename="m0.py").parent
    (directory / "cereyan.toml").write_text('[server]\nengine_scope = "projects"\n')
    report = report_of(run_cli("check", str(directory), "--json"))
    [finding] = [f for f in report["findings"] if f["kind"] == "engines"]
    assert finding["level"] == "error"
    assert "'module'" in finding["message"] and "'project'" in finding["message"]


def test_processors_above_the_cpus_are_a_warning(write_module, isolated_home, monkeypatch):
    from cereyan import check
    from cereyan.check import check_directory

    directory = write_module("busy", _module("c0", "w0"), filename="m0.py").parent
    (directory / "cereyan.toml").write_text("[server]\nmax_engines = 8\nwarm_engines = 8\n")
    monkeypatch.setattr(check, "_cpu_count", lambda: 4)
    [finding] = [f for f in check_directory(str(directory))["findings"] if f["kind"] == "engines"]
    assert finding["level"] == "warning"
    assert "max_engines is 8, above this machine's 4 CPUs" in finding["message"]
    monkeypatch.setattr(check, "_cpu_count", lambda: 8)
    assert [f for f in check_directory(str(directory))["findings"] if f["kind"] == "engines"] == []
