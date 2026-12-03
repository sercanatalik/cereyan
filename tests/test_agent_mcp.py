"""1.2 MCP server: HTTP transport, tools, resources, prompts, attribution, and the stdio proxy."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest

from server_helpers import ServerProcess

TOKEN = "mcp-token"
SNAPSHOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mcp_snapshot.json")

PIPELINE = '''
from datetime import date
from cereyan import App, Cron, artifacts, task, wait_for_input

app = App("agent")

@task
def step(day: date):
    return str(day)

@app.flow(mcp_tool=True)
def etl(day: date = date(2026, 9, 6), n: int = 1):
    step(day)
    artifacts.create_markdown(f"ran for {day}", key="etl-note")
    return str(day)

@app.flow
def boom():
    raise ValueError("kaboom")

@app.flow
def ask():
    return wait_for_input("Go?")

@app.flow(schedule=Cron("0 3 1 1 *", timezone="UTC"))
def nightly():
    return "ok"
'''


@pytest.fixture
def agent(isolated_home, tmp_path):
    from cereyan import engine

    engine.close_store()
    d = tmp_path / "agent"
    d.mkdir()
    (d / "pipeline.py").write_text(PIPELINE)
    srv = ServerProcess(str(isolated_home), str(d), env={"CEREYAN_TOKEN": TOKEN})
    from cereyan.client import Client

    srv.client = Client(srv.info["url"], token=TOKEN)
    srv.session = None
    srv.counter = 0
    try:
        yield srv
    finally:
        srv.stop()


def rpc(srv, method, params=None, *, token=TOKEN, notification=False):
    srv.counter += 1
    msg = {"jsonrpc": "2.0", "method": method}
    if params is not None:
        msg["params"] = params
    if not notification:
        msg["id"] = srv.counter
    headers = {"content-type": "application/json"}
    if token:
        headers["authorization"] = f"Bearer {token}"
    if srv.session:
        headers["Mcp-Session-Id"] = srv.session
    req = urllib.request.Request(srv.info["url"] + "/mcp", data=json.dumps(msg).encode(), headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=10) as resp:
        sid = resp.headers.get("Mcp-Session-Id")
        if sid:
            srv.session = sid
        raw = resp.read()
        return resp.status, (json.loads(raw) if raw else None)


def call(srv, tool, **arguments):
    status, body = rpc(srv, "tools/call", {"name": tool, "arguments": arguments})
    assert status == 200, body
    if "error" in body:
        return body["error"]
    result = body["result"]
    text = result["content"][0]["text"]
    return {"isError": result["isError"], "data": json.loads(text) if not result["isError"] else text}


def test_initialize_token_and_listing(agent):
    with pytest.raises(urllib.error.HTTPError) as err:
        rpc(agent, "initialize", {"clientInfo": {"name": "x"}}, token=None)
    assert err.value.code == 401
    status, body = rpc(agent, "initialize", {"protocolVersion": "2025-06-18", "clientInfo": {"name": "claude-code", "version": "1"}, "capabilities": {}})
    assert status == 200 and body["result"]["protocolVersion"] == "2025-06-18"
    assert set(body["result"]["capabilities"]) == {"tools", "resources", "prompts"}
    assert agent.session
    status, body = rpc(agent, "notifications/initialized", notification=True)
    assert status == 202 and body is None
    assert rpc(agent, "ping")[1]["result"] == {}
    status, body = rpc(agent, "tools/call", {"name": "nope", "arguments": {}})
    assert body["error"]["code"] == -32602
    assert rpc(agent, "no/such")[1]["error"]["code"] == -32601
    req = urllib.request.Request(agent.info["url"] + "/mcp", headers={"authorization": f"Bearer {TOKEN}"})
    with pytest.raises(urllib.error.HTTPError) as err:
        urllib.request.urlopen(req, timeout=5)
    assert err.value.code == 405



def _keys(payload):
    """The top-level keys of a tool result, plus the item fields of every list it holds."""
    assert not payload["isError"], payload
    data = payload["data"]
    shape = {"keys": sorted(data)}
    items = {}
    for key, value in data.items():
        if isinstance(value, list) and value and isinstance(value[0], dict):
            items[key] = sorted(value[0])
    if items:
        shape["items"] = {k: items[k] for k in sorted(items)}
    return shape


def _response_keys(srv):
    """Call every tool against real data and record the top-level keys of what it returns."""
    etl = next(f for f in call(srv, "list_flows")["data"]["flows"] if f["name"] == "etl")
    keys = {}

    started = call(srv, "run_flow", flow="etl", parameters={"day": "2026-09-01"})
    keys["run_flow"] = {"default": _keys(started)}
    srv.wait_run(started["data"]["run"]["id"])

    failed = call(srv, "run_flow", flow="boom")["data"]["run"]
    srv.wait_run(failed["id"])

    keys["list_flows"] = {"default": _keys(call(srv, "list_flows"))}
    keys["list_runs"] = {"default": _keys(call(srv, "list_runs"))}
    keys["get_run"] = {"default": _keys(call(srv, "get_run", run_id=started["data"]["run"]["id"]))}
    keys["run_logs"] = {"default": _keys(call(srv, "run_logs", run_id=failed["id"]))}
    keys["list_events"] = {"default": _keys(call(srv, "list_events"))}
    keys["list_artifacts"] = {"default": _keys(call(srv, "list_artifacts"))}
    keys["list_rules"] = {"default": _keys(call(srv, "list_rules"))}
    keys["explain_failure"] = {"default": _keys(call(srv, "explain_failure", run_id=failed["id"]))}

    created_bf = call(srv, "backfill", flow="etl", parameter="day", start="2026-02-01", end="2026-02-02", dry_run=False)
    keys["backfill"] = {
        "dry run": _keys(call(srv, "backfill", flow="etl", parameter="day", start="2026-01-01", end="2026-01-03")),
        "dry_run false": _keys(created_bf),
    }
    status = created_bf["data"]["backfill"]
    bf_id = status.get("backfill", status)["id"]
    keys["list_backfills"] = {"default": _keys(call(srv, "list_backfills", flow="etl"))}
    keys["get_backfill"] = {"default": _keys(call(srv, "get_backfill", backfill_id=bf_id))}
    keys["cancel_backfill"] = {"default": _keys(call(srv, "cancel_backfill", backfill_id=bf_id))}
    keys["get_flow_source"] = {"default": _keys(call(srv, "get_flow_source", flow="etl"))}
    keys["server_health"] = {"default": _keys(call(srv, "server_health"))}
    keys["list_resources"] = {"default": _keys(call(srv, "list_resources"))}
    keys["flow_dependencies"] = {"default": _keys(call(srv, "flow_dependencies", flow="etl"))}
    keys["check_flows"] = {"default": _keys(call(srv, "check_flows"))}
    rerun = call(srv, "rerun_run", run_id=started["data"]["run"]["id"])
    keys["rerun_run"] = {"default": _keys(rerun)}
    srv.wait_run(rerun["data"]["run"]["id"])
    keys["compare_runs"] = {"default": _keys(call(srv, "compare_runs", run_id=started["data"]["run"]["id"], other_run_id=rerun["data"]["run"]["id"]))}
    keys["flow__agent__etl"] = {"default": _keys(call(srv, "flow__agent__etl", day="2026-09-03"))}

    paused = call(srv, "run_flow", flow="ask")["data"]["run"]
    srv.wait_run(paused["id"], until=lambda r: r["state"]["type"] == "Paused")
    keys["resume_run"] = {"default": _keys(call(srv, "resume_run", run_id=paused["id"], input={"go": True}))}
    srv.wait_run(paused["id"])

    doomed = call(srv, "run_flow", flow="ask")["data"]["run"]
    srv.wait_run(doomed["id"], until=lambda r: r["state"]["type"] == "Paused")
    keys["cancel_run"] = {"default": _keys(call(srv, "cancel_run", run_id=doomed["id"]))}

    sched = srv.client._request("POST", f"/api/flows/{etl['id']}/schedules", body={"kind": "cron", "cron": "0 3 1 1 *"})
    keys["pause_schedule"] = {"default": _keys(call(srv, "pause_schedule", schedule_id=sched["id"]))}
    keys["resume_schedule"] = {"default": _keys(call(srv, "resume_schedule", schedule_id=sched["id"]))}

    keys["list_schedules"] = {"default": _keys(call(srv, "list_schedules"))}
    made = call(srv, "create_schedule", flow="etl", kind="interval", interval=86400)
    keys["create_schedule"] = {"default": _keys(made)}
    made_id = made["data"]["schedule"]["id"]
    keys["edit_schedule"] = {"default": _keys(call(srv, "edit_schedule", schedule_id=made_id, interval=43200))}
    keys["delete_schedule"] = {"default": _keys(call(srv, "delete_schedule", schedule_id=made_id))}

    waiting = call(srv, "run_flow", flow="ask")["data"]["run"]
    srv.wait_run(waiting["id"], until=lambda r: r["state"]["type"] == "Paused")
    keys["list_waiting_runs"] = {"default": _keys(call(srv, "list_waiting_runs"))}
    keys["send_message"] = {"default": _keys(call(srv, "send_message", run_id=waiting["id"], topic="note", payload={"n": 1}))}
    keys["pause_scheduler"] = {"default": _keys(call(srv, "pause_scheduler", reason="snapshot"))}
    keys["resume_scheduler"] = {"default": _keys(call(srv, "resume_scheduler"))}
    keys["list_workers"] = {"default": _keys(call(srv, "list_workers"))}

    keys["set_variable"] = {"default": _keys(call(srv, "set_variable", name="snapshot", value="v"))}
    call(srv, "set_variable", name="snapshot_secret", value="hidden", secret=True)
    keys["list_variables"] = {"default": _keys(call(srv, "list_variables"))}
    keys["delete_variable"] = {"default": _keys(call(srv, "delete_variable", name="snapshot"))}

    keys["queue_status"] = {"default": _keys(call(srv, "queue_status"))}
    task_run = call(srv, "get_run", run_id=started["data"]["run"]["id"])["data"]["task_runs"][0]
    keys["get_task_run"] = {"default": _keys(call(srv, "get_task_run", task_run_id=task_run["id"]))}
    rule = srv.client._request("POST", "/api/rules", body={
        "name": "snapshot", "when": {"events": ["snapshot.ready"]}, "do": [{"kind": "run_flow", "flow": "etl"}], "once": "never",
    })
    keys["emit_event"] = {"default": _keys(call(srv, "emit_event", name="snapshot.ready", payload={"n": 1}))}
    fired = None
    for _ in range(100):
        fired = call(srv, "list_rule_firings", rule_id=rule["id"])
        if fired["data"]["firings"]:
            break
        time.sleep(0.05)
    keys["list_rule_firings"] = {"default": _keys(fired)}

    nightly = call(srv, "list_schedules", flow="nightly")["data"]["schedules"][0]
    upcoming = call(srv, "list_upcoming_runs", flow="nightly", fires=2)
    keys["list_upcoming_runs"] = {"default": _keys(upcoming)}
    fire = upcoming["data"]["upcoming"][0]["scheduled_time"]
    keys["skip_schedule_fires"] = {"default": _keys(call(srv, "skip_schedule_fires", schedule_id=nightly["id"], fires=[fire]))}
    keys["unskip_schedule_fire"] = {"default": _keys(call(srv, "unskip_schedule_fire", schedule_id=nightly["id"], fire=fire))}

    loop = call(srv, "create_schedule", flow="etl", kind="continuous", delay=3600)["data"]["schedule"]
    # Its first run starts at once; the tool applies once the next one is waiting out the delay.
    joined = None
    for _ in range(400):
        joined = call(srv, "run_schedule_now", schedule_id=loop["id"])
        if not joined["isError"]:
            break
        time.sleep(0.05)
    keys["run_schedule_now"] = {"default": _keys(joined)}
    call(srv, "delete_schedule", schedule_id=loop["id"])
    return {name: keys[name] for name in sorted(keys)}


def test_mcp_snapshot(agent):
    """Pin the whole MCP surface; docs/reference/mcp.md is generated from this file."""
    status, body = rpc(agent, "initialize", {"protocolVersion": "2025-06-18", "clientInfo": {"name": "snapshot", "version": "1"}, "capabilities": {}})
    assert status == 200
    handshake = body["result"]
    # The version moves with every release and says nothing about the protocol surface.
    handshake["serverInfo"].pop("version", None)
    snapshot = {
        "handshake": handshake,
        "tools": rpc(agent, "tools/list")[1]["result"]["tools"],
        "resources": rpc(agent, "resources/list")[1]["result"]["resources"],
        "resource_templates": rpc(agent, "resources/templates/list")[1]["result"]["resourceTemplates"],
        "prompts": rpc(agent, "prompts/list")[1]["result"]["prompts"],
        # Rendered with placeholder arguments, so the page can show what the model is actually told.
        "prompt_messages": {
            p["name"]: rpc(agent, "prompts/get", {"name": p["name"], "arguments": {a["name"]: f"<{a['name']}>" for a in p["arguments"]}})[1]["result"]["messages"]
            for p in rpc(agent, "prompts/list")[1]["result"]["prompts"]
        },
        "response_keys": _response_keys(agent),
    }
    if os.environ.get("CEREYAN_UPDATE_SNAPSHOTS"):
        with open(SNAPSHOT, "w") as fh:
            json.dump(snapshot, fh, indent=2, sort_keys=True)
            fh.write("\n")
    with open(SNAPSHOT) as fh:
        expected = json.load(fh)
    assert snapshot == expected, (
        f"the MCP surface changed; set CEREYAN_UPDATE_SNAPSHOTS=1 to refresh {os.path.relpath(SNAPSHOT)}"
        " and run `just docs` to regenerate docs/reference/mcp.md"
    )


def test_run_flow_attribution_and_explain_failure(agent):
    rpc(agent, "initialize", {"clientInfo": {"name": "claude-code"}})
    flows = call(agent, "list_flows")["data"]["flows"]
    assert {f["name"] for f in flows} == {"etl", "boom", "ask", "nightly"}
    created = call(agent, "run_flow", flow="etl", parameters={"day": "2026-09-01", "n": 2}, tags=["agent"])
    assert not created["isError"]
    run = created["data"]["run"]
    assert run["created_by"] == "mcp:claude-code" and "agent" in run["tags"]
    done = agent.wait_run(run["id"])
    assert done["state"]["type"] == "Completed"
    got = call(agent, "get_run", run_id=run["id"])["data"]
    assert got["run"]["id"] == run["id"] and len(got["task_runs"]) == 1
    logs = call(agent, "run_logs", run_id=run["id"], min_level=20)["data"]["logs"]
    assert any("started" in l["message"] for l in logs)
    failed = call(agent, "run_flow", flow="boom")["data"]["run"]
    agent.wait_run(failed["id"])
    explained = call(agent, "explain_failure", run_id=failed["id"])["data"]
    assert "kaboom" in explained["verdict"]
    assert any("kaboom" in l["message"] for l in explained["error_logs"])
    assert any(e["name"] == "run.failed" for e in explained["events"])
    listed = call(agent, "list_runs", state_type="Failed")["data"]["runs"]
    assert [r["id"] for r in listed] == [failed["id"]]
    bad = call(agent, "run_flow", flow="missing")
    assert bad["isError"] and "missing" in bad["data"]
    # Without a session the run is still attributed, as unknown.
    agent.session = None
    anon = call(agent, "run_flow", flow="etl")["data"]["run"]
    assert anon["created_by"] == "mcp:unknown"


def test_backfill_dry_run_resume_and_variables(agent):
    rpc(agent, "initialize", {"clientInfo": {"name": "cursor"}})
    plan = call(agent, "backfill", flow="etl", parameter="day", start="2026-01-01", end="2026-01-05")["data"]
    assert plan["dry_run"] is True and plan["runs"] == 5
    assert call(agent, "list_runs", flow="etl")["data"]["runs"] == []
    real = call(agent, "backfill", flow="etl", parameter="day", start="2026-01-01", end="2026-01-03", dry_run=False)["data"]
    assert real["backfill"]["total"] == 3
    paused = call(agent, "run_flow", flow="ask")["data"]["run"]
    agent.wait_run(paused["id"], until=lambda r: r["state"]["type"] == "Paused")
    resumed = call(agent, "resume_run", run_id=paused["id"], input={"go": True})["data"]["run"]
    assert resumed["state"]["type"] == "Scheduled" and resumed["state"]["name"] == "Resuming"
    assert agent.wait_run(paused["id"])["state"]["type"] == "Completed"
    var = call(agent, "set_variable", name="region", value="eu", tags=["infra"])["data"]["variable"]
    assert var["name"] == "region" and var["value"] == "eu"
    secret = call(agent, "set_variable", name="api_key", value="s3", secret=True)["data"]["variable"]
    assert secret["secret"] is True and secret["value"] != "s3"
    cancelled = call(agent, "cancel_run", run_id=real["backfill"]["id"])
    assert cancelled is not None
    status, body = rpc(agent, "resources/templates/list")
    assert [t["uriTemplate"] for t in body["result"]["resourceTemplates"]] == ["cereyan://runs/{id}/logs", "cereyan://runs/{id}/artifacts"]
    status, body = rpc(agent, "resources/read", {"uri": f"cereyan://runs/{paused['id']}/logs"})
    contents = body["result"]["contents"][0]
    assert contents["mimeType"] == "application/json" and json.loads(contents["text"])["run_id"] == paused["id"]
    status, body = rpc(agent, "prompts/get", {"name": "diagnose_run", "arguments": {"run_id": "7"}})
    assert "explain_failure" in body["result"]["messages"][0]["content"]["text"]
    assert rpc(agent, "prompts/list")[1]["result"]["prompts"][0]["name"] == "diagnose_run"


def test_stdio_proxy_round_trip_and_no_server(agent, isolated_home, tmp_path):
    env = dict(os.environ, CEREYAN_HOME=str(isolated_home), CEREYAN_TOKEN=TOKEN)
    messages = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"clientInfo": {"name": "stdio-host"}}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "list_flows", "arguments": {}}},
    ]
    proc = subprocess.run([sys.executable, "-m", "cereyan", "mcp"], env=env, input="".join(json.dumps(m) + "\n" for m in messages),
                          capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr
    replies = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    assert [r["id"] for r in replies] == [1, 2]
    assert replies[0]["result"]["serverInfo"]["name"] == "cereyan"
    flows = json.loads(replies[1]["result"]["content"][0]["text"])["flows"]
    assert {f["name"] for f in flows} == {"etl", "boom", "ask", "nightly"}
    # No server: every request gets a -32000 error, and the process stays up until EOF.
    empty_home = tmp_path / "empty_home"
    env2 = dict(os.environ, CEREYAN_HOME=str(empty_home))
    env2.pop("CEREYAN_TOKEN", None)
    proc = subprocess.run([sys.executable, "-m", "cereyan", "mcp"], env=env2, input=json.dumps(messages[0]) + "\n" + json.dumps(messages[2]) + "\n",
                          capture_output=True, text=True, timeout=60)
    replies = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    assert proc.returncode == 0 and len(replies) == 2
    assert all(r["error"]["code"] == -32000 and "server" in r["error"]["message"] for r in replies)


def test_schedule_tools_reach_and_guard(agent):
    """The dead end this closes, plus the two guards on code-declared schedules."""
    rpc(agent, "initialize", {"clientInfo": {"name": "claude-code"}})

    # A schedule declared in code that has never fired is still discoverable, and
    # the id it yields is the one pause_schedule wants. This was the dead end:
    # no tool returned a schedule id, so pause_schedule could not be reached.
    listed = call(agent, "list_schedules")["data"]["schedules"]
    nightly = next(s for s in listed if s["flow"] == "nightly")
    assert nightly["source"] == "code" and nightly["active"]
    assert nightly["next_fire"], "a schedule that has never fired still reports its next fire"
    paused = call(agent, "pause_schedule", schedule_id=nightly["id"])
    assert not paused["isError"] and not paused["data"]["schedule"]["active"]
    call(agent, "resume_schedule", schedule_id=nightly["id"])

    # Filters narrow to a flow, and the tool answers for one flow or for all.
    only = call(agent, "list_schedules", flow="nightly")["data"]["schedules"]
    assert [s["flow"] for s in only] == ["nightly"]

    # A schedule an agent creates is attributed to it and carries its fire times.
    made = call(agent, "create_schedule", flow="etl", kind="cron", cron="0 4 1 1 *")
    assert not made["isError"], made
    assert made["data"]["schedule"]["source"] == "mcp"
    assert len(made["data"]["next_fires"]) == 3
    assert "note" not in made["data"], "etl declares no schedule of its own"
    made_id = made["data"]["schedule"]["id"]

    # Creating a second schedule on a flow that declares one in code is legal,
    # and says so rather than failing.
    second = call(agent, "create_schedule", flow="nightly", kind="interval", interval=86400)
    assert "already has a schedule declared in its code" in second["data"]["note"]
    call(agent, "delete_schedule", schedule_id=second["data"]["schedule"]["id"])

    # Editing a code-declared schedule lasts only until the declaration applies
    # again at the next restart, which an agent has to be told.
    edited = call(agent, "edit_schedule", schedule_id=nightly["id"], cron="0 5 1 1 *")
    assert "until the server restarts" in edited["data"]["note"]
    # Editing one the agent made says nothing, because it has no declaration.
    quiet = call(agent, "edit_schedule", schedule_id=made_id, cron="0 6 1 1 *")
    assert "note" not in quiet["data"]

    # Deleting a code-declared schedule is refused: startup would recreate it, so
    # reporting success would be untrue.
    refused = call(agent, "delete_schedule", schedule_id=nightly["id"])
    assert refused["isError"] and "pause_schedule" in refused["data"]
    assert call(agent, "list_schedules", flow="nightly")["data"]["schedules"], "still there"

    # One the agent made deletes normally.
    gone = call(agent, "delete_schedule", schedule_id=made_id)
    assert not gone["isError"] and gone["data"]["deleted"]
    assert made_id not in [s["id"] for s in call(agent, "list_schedules")["data"]["schedules"]]


def test_messages_must_be_json(agent):
    run_id = agent.client.submit("agent", "ask")["id"]
    agent.wait_run(run_id, until=lambda r: r["state"]["type"] == "Paused")

    def post(content_type, msg):
        headers = {"content-type": content_type, "authorization": f"Bearer {TOKEN}"}
        req = urllib.request.Request(agent.info["url"] + "/mcp", data=json.dumps(msg).encode(), headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    # text/plain is what a page on another site can send without a preflight.
    cancel = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
              "params": {"name": "cancel_run", "arguments": {"run_id": run_id}}}
    status, body = post("text/plain", cancel)
    assert status == 415 and body["id"] is None and "application/json" in body["error"]["message"]
    assert agent.client.get_run(run_id)["state"]["type"] == "Paused"
    # Case and parameters in the media type do not matter.
    status, body = post("Application/JSON; charset=utf-8", {"jsonrpc": "2.0", "id": 2, "method": "ping"})
    assert (status, body["result"]) == (200, {})


def tool_map(srv):
    return {t["name"]: t for t in rpc(srv, "tools/list")[1]["result"]["tools"]}


def test_annotations_and_flow_tools(agent):
    rpc(agent, "initialize", {"clientInfo": {"name": "annot"}})
    tools = tool_map(agent)
    assert tools["get_run"]["annotations"] == {"readOnlyHint": True, "destructiveHint": False}
    assert tools["run_flow"]["annotations"] == {"readOnlyHint": False, "destructiveHint": False}
    assert tools["cancel_run"]["annotations"]["destructiveHint"] is True
    assert tools["set_variable"]["annotations"]["destructiveHint"] is True
    assert all("annotations" in t for t in tools.values())
    # etl opted in; boom did not.
    flow_tool = tools["flow__agent__etl"]
    assert "day" in flow_tool["inputSchema"]["properties"] and flow_tool["annotations"]["readOnlyHint"] is False
    assert "flow__agent__boom" not in tools
    started = call(agent, "flow__agent__etl", day="2026-09-02")
    assert started["isError"] is False and started["data"]["run"]["parameters"]["day"] == "2026-09-02"
    assert agent.wait_run(started["data"]["run"]["id"])["state"]["type"] == "Completed"
    missing = call(agent, "flow__agent__boom")
    assert missing["code"] == -32602


def test_new_read_tools_and_rerun(agent, tmp_path):
    rpc(agent, "initialize", {"clientInfo": {"name": "reader"}})
    source = call(agent, "get_flow_source", flow="etl")["data"]
    assert "def etl(" in source["source"] and source["truncated"] is False
    assert source["path"].endswith("pipeline.py") and source["module"] == "pipeline"

    call(agent, "set_variable", name="plain", value={"a": 1})
    call(agent, "set_variable", name="hidden", value="s3cret", secret=True)
    rows = {v["name"]: v for v in call(agent, "list_variables")["data"]["variables"]}
    assert rows["plain"]["value"] == {"a": 1} and rows["plain"]["secret"] is False
    assert rows["hidden"]["secret"] is True and "value" not in rows["hidden"]
    assert "s3cret" not in json.dumps(rows)

    health = call(agent, "server_health")["data"]
    assert {"engines", "queued", "resources", "schedules", "auth", "exposed", "read_only", "served_dir"} <= set(health)
    assert health["auth"] is True and health["read_only"] is False and health["schedules"] >= 1
    assert "resources" in call(agent, "list_resources")["data"]
    deps = call(agent, "flow_dependencies", flow="etl")["data"]
    assert deps == {"flow": "etl", "project": "agent", "upstreams": [], "batch_key": None, "triggers": []}

    original = call(agent, "run_flow", flow="etl", parameters={"day": "2026-09-04", "n": 3})["data"]["run"]
    agent.wait_run(original["id"])
    again = call(agent, "rerun_run", run_id=original["id"])["data"]
    assert again["rerun_of"] == original["id"] and again["run"]["id"] != original["id"]
    assert again["run"]["parameters"] == {"day": "2026-09-04", "n": 3}
    assert again["run"]["created_by"] == "mcp:reader"

    report = call(agent, "check_flows")["data"]
    assert report["ok"] is True and report["errors"] == 0 and "findings" in report
    assert {f["name"] for f in report["flows"]} >= {"etl", "boom", "ask", "nightly"}
    assert call(agent, "rerun_run", run_id=999999)["isError"] is True


def test_prompts(agent):
    names = [p["name"] for p in rpc(agent, "prompts/list")[1]["result"]["prompts"]]
    assert names == ["diagnose_run", "unstick_run", "health_check", "plan_backfill"]
    text = rpc(agent, "prompts/get", {"name": "health_check"})[1]["result"]["messages"][0]["content"]["text"]
    assert "server_health" in text and "list_runs" in text and "list_schedules" in text
    plan = rpc(agent, "prompts/get", {"name": "plan_backfill", "arguments": {"flow": "etl", "parameter": "day", "start": "2026-01-01", "end": "2026-01-31"}})
    text = plan[1]["result"]["messages"][0]["content"]["text"]
    assert "etl" in text and "2026-01-31" in text and "dry_run" in text
    assert rpc(agent, "prompts/get", {"name": "nope"})[1]["error"]["code"] == -32602


def test_read_only_mode(isolated_home, tmp_path):
    from cereyan import engine

    engine.close_store()
    d = tmp_path / "ro"
    d.mkdir()
    (d / "pipeline.py").write_text(PIPELINE)
    with pytest.raises(RuntimeError, match="CEREYAN_MCP_READ_ONLY"):
        ServerProcess(str(isolated_home), str(d), env={"CEREYAN_TOKEN": TOKEN, "CEREYAN_MCP_READ_ONLY": "maybe"})
    srv = ServerProcess(str(isolated_home), str(d), env={"CEREYAN_TOKEN": TOKEN, "CEREYAN_MCP_READ_ONLY": "yes"})
    from cereyan.client import Client

    srv.client = Client(srv.info["url"], token=TOKEN)
    srv.session = None
    srv.counter = 0
    try:
        status, body = rpc(srv, "initialize", {"clientInfo": {"name": "ro"}})
        assert status == 200 and "read-only" in body["result"]["instructions"]
        instructions = body["result"]["instructions"]
        assert "cereyan://guide" in instructions and len(instructions) <= 1200
        with open(SNAPSHOT) as fh:
            changing = [t["name"] for t in json.load(fh)["tools"] if not t["annotations"]["readOnlyHint"]]
        assert len(changing) > 15 and not [name for name in changing if name in _words(instructions)]
        assert not _unknown_names(instructions, _known_names(srv))
        guide = rpc(srv, "resources/read", {"uri": "cereyan://guide"})[1]["result"]["contents"][0]["text"]
        note, _, rest = guide.partition("\n\n")
        assert note.startswith("> ") and "read-only" in note and rest == _skill_body()
        tools = tool_map(srv)
        assert all(t["annotations"]["readOnlyHint"] for t in tools.values())
        assert "list_runs" in tools and "server_health" in tools
        assert not {"run_flow", "cancel_run", "set_variable", "rerun_run"} & set(tools)
        assert {"queue_status", "list_upcoming_runs", "list_rule_firings", "get_task_run"} <= set(tools)
        changing = ["run_schedule_now", "skip_schedule_fires", "unskip_schedule_fire", "emit_event", "delete_variable"]
        assert not set(changing) & set(tools)
        for name, arguments in zip(changing, [{"schedule_id": 1}, {"schedule_id": 1, "next": 1}, {"schedule_id": 1, "fire": 1}, {"name": "ro.event"}, {"name": "x"}]):
            refused = call(srv, name, **arguments)
            assert refused["isError"] is True and "read-only" in refused["data"], name
        assert call(srv, "list_events", name="ro.event")["data"]["events"] == []
        assert call(srv, "queue_status")["isError"] is False
        assert not any(name.startswith("flow__") for name in tools)
        refused = call(srv, "run_flow", flow="etl")
        assert refused["isError"] is True and "read-only" in refused["data"]
        refused = call(srv, "flow__agent__etl", day="2026-09-02")
        assert refused["isError"] is True and "read-only" in refused["data"]
        assert call(srv, "list_runs")["isError"] is False
        assert call(srv, "server_health")["data"]["read_only"] is True
        assert call(srv, "no_such_tool")["code"] == -32602
        entries = {(e["table"], e["key"]): e for e in srv.client._request("GET", "/api/settings/environment")["configuration"]}
        assert (entries["server", "mcp_read_only"]["value"], entries["server", "mcp_read_only"]["source"]) == (True, "env")
    finally:
        srv.stop()


def test_run_flow_for_later(agent):
    srv = agent
    out = call(srv, "run_flow", flow="etl", parameters={"day": "2026-09-05"}, delay_seconds=120)
    run = out["data"]["run"]
    assert run["state"]["type"] == "Scheduled" and run["scheduled_time"] and "later" in out["data"]["note"]
    srv.client.cancel(run["id"])
    out = call(srv, "run_flow", flow="etl", parameters={"day": "2026-09-05"}, at="2099-01-01T00:00:00Z")
    assert out["data"]["run"]["scheduled_time"] > 4_000_000_000 * 1_000_000
    srv.client.cancel(out["data"]["run"]["id"])
    bad = call(srv, "run_flow", flow="etl", at="2099-01-01T00:00:00Z", delay_seconds=5)
    assert "not both" in json.dumps(bad)


def test_rerun_run_from_failure(agent):
    srv = agent
    failed = call(srv, "run_flow", flow="boom")["data"]["run"]
    srv.wait_run(failed["id"])
    out = call(srv, "rerun_run", run_id=failed["id"], **{"from": "failure"})["data"]
    assert out["rerun_of"] == failed["id"] and out["from"] == "failure" and "retry" in out["note"]
    assert out["run"]["created_by"].startswith("mcp:") and out["run"]["parent_run_id"] == failed["id"]
    srv.wait_run(out["run"]["id"])


def test_get_run_lists_task_state(agent):
    srv = agent
    run = call(srv, "run_flow", flow="etl", parameters={"day": "2026-09-04"})["data"]["run"]
    srv.wait_run(run["id"])
    srv.client._request("POST", f"/api/runs/{run['id']}/state", body={"scope": "step-0", "key": "job_id", "value": "j-9"})
    out = call(srv, "get_run", run_id=run["id"])["data"]
    noted = [s for s in out["task_state"] if s["scope"] == "step-0"]
    assert noted == [{"scope": "step-0", "key": "job_id", "value": "j-9", "updated_at": noted[0]["updated_at"]}]
    # The body's return value is listed too, as the flow-level note `result`.
    assert [s["key"] for s in out["task_state"] if s["scope"] == ""] == ["result"]


def test_backfill_values_and_missing_only_dry_run(agent):
    srv = agent
    plan = call(srv, "backfill", flow="etl", parameter="day", values=["2026-05-01", "2026-05-02", "2026-05-01"])["data"]
    assert plan["dry_run"] is True and plan["runs"] == 2
    done = call(srv, "run_flow", flow="etl", parameters={"day": "2026-05-01"})["data"]["run"]
    srv.wait_run(done["id"])
    plan = call(srv, "backfill", flow="etl", parameter="day", values=["2026-05-01", "2026-05-02"], missing_only=True)["data"]
    assert plan["runs"] == 1


OPS = '''
from cereyan import App, Continuous, Cron, Interval, get_run_logger, task, wait_for_input
import time

app = App("ops")

@app.flow
def chatty(n: int = 1200):
    log = get_run_logger()
    for i in range(n):
        log.info("line %d", i)

@app.flow
def noisy(n: int = 1100):
    log = get_run_logger()
    for i in range(n):
        log.warning("warn %d", i)
    log.error("the last straw")
    raise RuntimeError("noisy failed")

@task
def crack():
    get_run_logger().warning("about to crack")
    raise ValueError("cracked")

@app.flow
def brittle():
    crack()

@app.flow
def ask():
    return wait_for_input("Go?")

@app.flow
def twin():
    return "ops"

@app.flow(name="load v2.1", mcp_tool=True)
def load(n: int = 1):
    return n

@app.flow(name="a b", mcp_tool=True)
def a_space():
    return "space"

@app.flow(name="a.b", mcp_tool=True)
def a_dot():
    return "dot"

@app.flow(max_concurrent=1)
def single(seconds: float = 0.0):
    time.sleep(seconds)

@app.flow(schedule=Continuous(delay="1h"))
def looping():
    return "ok"

@app.flow(schedule=Cron("0 3 * * *", timezone="UTC"))
def daily():
    return "ok"
'''

OTHER = '''
from cereyan import App

app = App("other")

@app.flow
def twin():
    return "other"
'''


def _serve(isolated_home, d, env=None):
    from cereyan import engine
    from cereyan.client import Client

    engine.close_store()
    srv = ServerProcess(str(isolated_home), str(d), env={"CEREYAN_TOKEN": TOKEN, **(env or {})})
    srv.client = Client(srv.info["url"], token=TOKEN)
    srv.session = None
    srv.counter = 0
    return srv


@pytest.fixture
def ops(isolated_home, tmp_path):
    d = tmp_path / "ops"
    d.mkdir()
    (d / "ops.py").write_text(OPS)
    (d / "other.py").write_text(OTHER)
    srv = _serve(isolated_home, d)
    try:
        yield srv
    finally:
        srv.stop()


def test_a_returned_cursor_continues_the_list(ops):
    ids = []
    for _ in range(5):
        run = call(ops, "run_flow", flow="twin", project="ops")["data"]["run"]
        ops.wait_run(run["id"])
        ids.append(run["id"])
    newest_first = ids[::-1]
    first = call(ops, "list_runs", flow="twin", limit=2)["data"]
    assert [r["id"] for r in first["runs"]] == newest_first[:2] and first["next_cursor"] is not None
    second = call(ops, "list_runs", flow="twin", limit=2, cursor=first["next_cursor"])["data"]
    assert [r["id"] for r in second["runs"]] == newest_first[2:4]
    # The cursor is accepted as text too, which is what its schema's string form is for.
    last = call(ops, "list_runs", flow="twin", limit=2, cursor=str(second["next_cursor"]))["data"]
    assert [r["id"] for r in last["runs"]] == newest_first[4:] and last["next_cursor"] is None
    bad = call(ops, "list_runs", cursor="abc")
    assert bad["isError"] and "cursor" in bad["data"]

    events = call(ops, "list_events", name="run.completed", limit=2)["data"]
    more = call(ops, "list_events", name="run.completed", limit=2, cursor=events["next_cursor"])["data"]
    seen = [e["id"] for e in events["events"]] + [e["id"] for e in more["events"]]
    assert len(seen) == 4 and len(set(seen)) == 4


def test_run_logs_reads_a_log_from_its_end(ops):
    run = call(ops, "run_flow", flow="chatty")["data"]["run"]
    ops.wait_run(run["id"])
    tail = call(ops, "run_logs", run_id=run["id"], order="desc", limit=100, search="line ")["data"]
    assert tail["total"] == 1200 and tail["next_cursor"] is not None
    assert [l["message"] for l in tail["logs"]] == [f"line {i}" for i in range(1199, 1099, -1)]
    older = call(ops, "run_logs", run_id=run["id"], order="desc", limit=100, search="line ", cursor=tail["next_cursor"])["data"]
    assert [l["message"] for l in older["logs"]] == [f"line {i}" for i in range(1099, 999, -1)]
    assert "total" not in older
    # Without order the log is read from its start, as before, and its cursor goes forward.
    head = call(ops, "run_logs", run_id=run["id"], limit=3, search="line ")["data"]
    assert [l["message"] for l in head["logs"]] == ["line 0", "line 1", "line 2"]
    nxt = call(ops, "run_logs", run_id=run["id"], limit=3, search="line ", cursor=head["next_cursor"])["data"]
    assert [l["message"] for l in nxt["logs"]] == ["line 3", "line 4", "line 5"]
    bad = call(ops, "run_logs", run_id=run["id"], order="sideways")
    assert bad["isError"] and "order" in bad["data"]


def test_run_logs_of_one_task_run(ops):
    run = call(ops, "run_flow", flow="brittle")["data"]["run"]
    ops.wait_run(run["id"])
    task_run = call(ops, "get_run", run_id=run["id"])["data"]["task_runs"][0]
    lines = call(ops, "run_logs", run_id=run["id"], task_run_id=task_run["id"])["data"]["logs"]
    assert lines and all(l["task_run_id"] == task_run["id"] for l in lines)
    assert any("about to crack" in l["message"] for l in lines)
    assert len(lines) < len(call(ops, "run_logs", run_id=run["id"])["data"]["logs"])


def test_explain_failure_returns_the_latest_problems(ops):
    run = call(ops, "run_flow", flow="noisy")["data"]["run"]
    ops.wait_run(run["id"])
    logs = call(ops, "explain_failure", run_id=run["id"])["data"]["error_logs"]
    assert len(logs) == 50
    assert [l["id"] for l in logs] == sorted(l["id"] for l in logs)
    messages = [l["message"] for l in logs]
    assert any("the last straw" in m for m in messages) and "warn 0" not in messages


def test_waiting_runs_name_their_flow(ops):
    run = call(ops, "run_flow", flow="ask")["data"]["run"]
    ops.wait_run(run["id"], until=lambda r: r["state"]["type"] == "Paused")
    waiting = call(ops, "list_waiting_runs")["data"]["runs"]
    assert [(w["id"], w["flow"], w["project"], w["name"]) for w in waiting] == [(run["id"], "ask", "ops", run["name"])]
    assert waiting[0]["pending"]["prompt"] == "Go?"


def test_arguments_are_the_ones_the_schema_lists(ops):
    tools = tool_map(ops)
    assert "project" in tools["run_flow"]["inputSchema"]["properties"]
    ambiguous = call(ops, "run_flow", flow="twin")
    assert ambiguous["isError"]
    run = call(ops, "run_flow", flow="twin", project="other")["data"]["run"]
    assert run["project"] == "other"
    assert ops.wait_run(run["id"])["state"]["type"] == "Completed"
    before = len(call(ops, "list_runs", flow="twin")["data"]["runs"])
    stray = call(ops, "run_flow", flow="twin", project="ops", priority=9)
    assert stray["isError"] and "priority" in stray["data"]
    assert len(call(ops, "list_runs", flow="twin")["data"]["runs"]) == before
    assert call(ops, "list_runs", nope=1)["isError"]


def test_flow_tool_names_every_client_accepts(ops):
    import re

    names = [n for n in tool_map(ops) if n.startswith("flow__")]
    assert len(names) == 3 and all(re.fullmatch(r"[A-Za-z0-9_-]{1,64}", n) for n in names)
    assert "flow__ops__load_v2_1" in names
    run = call(ops, "flow__ops__load_v2_1", n=3)["data"]["run"]
    assert run["flow_name"] == "load v2.1"
    # `a b` and `a.b` map to one plain name, so each carries a suffix of its own.
    twins = sorted(n for n in names if n.startswith("flow__ops__a_b_"))
    assert len(twins) == 2
    started = {call(ops, n)["data"]["run"]["flow_name"] for n in twins}
    assert started == {"a b", "a.b"}
    # The names depend on the flows alone, so a second listing gives the same ones.
    assert sorted(n for n in tool_map(ops) if n.startswith("flow__ops__a_b_")) == twins


def _poll(what, timeout=10.0):
    """Call `what` until it returns something truthy."""
    import time

    deadline = time.time() + timeout
    while True:
        got = what()
        if got or time.time() > deadline:
            return got
        time.sleep(0.05)


def test_queue_status_says_what_holds_a_run(ops):
    # The continuous schedule's first run passes through the line as the server starts.
    assert _poll(lambda: call(ops, "queue_status")["data"]["in_line"] == [])
    empty = call(ops, "queue_status")["data"]
    assert empty["in_line"] == [] and empty["more"] == 0
    assert empty["processors"]["count"] >= 1 and empty["processors"]["hosts"][0]["host"] == "server"
    first = call(ops, "run_flow", flow="single", parameters={"seconds": 4})["data"]["run"]
    ops.wait_run(first["id"], until=lambda r: r["state"]["type"] == "Running")
    second = call(ops, "run_flow", flow="single")["data"]["run"]
    held = _poll(lambda: [l for l in call(ops, "queue_status")["data"]["in_line"] if l["run_id"] == second["id"]])
    assert held, "the second run never appeared in line"
    entry = held[0]
    assert (entry["flow"], entry["project"], entry["can_start"]) == ("single", "ops", False)
    assert "max_concurrent" in entry["reason"] and entry["waited_seconds"] >= 0
    running = call(ops, "queue_status")["data"]["running"]
    assert [r["run_id"] for r in running] == [first["id"]]
    assert call(ops, "queue_status", limit=1)["data"]["more"] == 0
    assert ops.wait_run(second["id"])["state"]["type"] == "Completed"


def test_upcoming_runs_and_skips(ops):
    later = call(ops, "run_flow", flow="twin", project="ops", delay_seconds=3600)["data"]["run"]
    upcoming = call(ops, "list_upcoming_runs", flow="twin", project="ops")["data"]
    assert (upcoming["flow"], upcoming["project"]) == ("twin", "ops")
    assert [(u["id"], u["scheduled_time"]) for u in upcoming["upcoming"]] == [(later["id"], later["scheduled_time"])]

    schedule = call(ops, "list_schedules", flow="daily")["data"]["schedules"][0]
    fires = call(ops, "list_upcoming_runs", flow="daily", fires=3)["data"]["upcoming"]
    assert fires and not any(f["skipped"] for f in fires)
    target = fires[0]["scheduled_time"]

    def skipped():
        return [f["scheduled_time"] for f in call(ops, "list_upcoming_runs", flow="daily", fires=3)["data"]["upcoming"] if f["skipped"]]

    out = call(ops, "skip_schedule_fires", schedule_id=schedule["id"], fires=[target])["data"]
    assert out["skipped"] == [target] and skipped() == [target]
    never = call(ops, "skip_schedule_fires", schedule_id=schedule["id"], fires=[target + 1_000_000])
    assert never["isError"] and skipped() == [target]
    assert call(ops, "skip_schedule_fires", schedule_id=schedule["id"])["isError"]
    restored = call(ops, "unskip_schedule_fire", schedule_id=schedule["id"], fire=target)["data"]
    assert restored["restored"] == target and skipped() == []
    assert call(ops, "unskip_schedule_fire", schedule_id=schedule["id"], fire=target)["isError"]
    by_count = call(ops, "skip_schedule_fires", schedule_id=schedule["id"], next=2)["data"]
    assert len(by_count["skipped"]) == 2 and skipped() == by_count["skipped"]
    # A continuous schedule has no fire times.
    loop = call(ops, "list_schedules", flow="looping")["data"]["schedules"][0]
    assert call(ops, "skip_schedule_fires", schedule_id=loop["id"], next=1)["isError"]


def test_run_schedule_now(ops):
    def loop():
        return call(ops, "list_schedules", flow="looping")["data"]["schedules"][0]

    def runs():
        return call(ops, "list_runs", flow="looping", limit=50)["data"]["runs"]

    def completed():
        return [r for r in runs() if r["state"]["type"] == "Completed"]

    # The loop's first run starts with the server and the next one then waits out the hour:
    # the tool is refused until that run is waiting, and with it the run completes now.
    assert _poll(lambda: not call(ops, "run_schedule_now", schedule_id=loop()["id"])["isError"], timeout=20)
    assert _poll(lambda: len(completed()) >= 2, timeout=20), runs()

    daily = call(ops, "list_schedules", flow="daily")["data"]["schedules"][0]
    count = len(call(ops, "list_runs", flow="daily", limit=50)["data"]["runs"])
    refused = call(ops, "run_schedule_now", schedule_id=daily["id"])
    assert refused["isError"] and "run_flow" in refused["data"]
    assert len(call(ops, "list_runs", flow="daily", limit=50)["data"]["runs"]) == count
    assert call(ops, "run_schedule_now", schedule_id=999_999)["isError"]


def test_rule_firings_events_and_task_runs(ops):
    on_failure = ops.client._request("POST", "/api/rules", body={
        "name": "on-failure", "when": {"events": ["run.failed"], "flows": ["brittle"]},
        "do": [{"kind": "run_flow", "flow": "daily"}], "once": "never",
    })
    on_ready = ops.client._request("POST", "/api/rules", body={
        "name": "on-ready", "when": {"events": ["orders.ready"]},
        "do": [{"kind": "run_flow", "flow": "daily"}], "once": "never",
    })
    run = call(ops, "run_flow", flow="brittle")["data"]["run"]
    ops.wait_run(run["id"])
    firings = _poll(lambda: call(ops, "list_rule_firings", rule_id=on_failure["id"])["data"]["firings"])
    assert firings and firings[0]["run_id"] == run["id"] and firings[0]["outcomes"]
    missing = call(ops, "list_rule_firings", rule_id=999_999)
    assert missing["isError"] and "not found" in missing["data"]

    emitted = call(ops, "emit_event", name="orders.ready", payload={"order": 7}, run_id=run["id"])["data"]["event"]
    assert emitted["name"] == "orders.ready" and emitted["payload"]["order"] == 7 and emitted["run_id"] == run["id"]
    listed = call(ops, "list_events", name="orders.ready")["data"]["events"]
    assert [e["id"] for e in listed] == [emitted["id"]]
    fired = _poll(lambda: call(ops, "list_rule_firings", rule_id=on_ready["id"])["data"]["firings"])
    assert fired and fired[0]["event_id"] == emitted["id"]
    reserved = call(ops, "emit_event", name="run.failed")
    assert reserved["isError"]
    assert [e["id"] for e in call(ops, "list_events", name="run.failed")["data"]["events"] if e["run_id"] is None] == []

    task_run = call(ops, "get_run", run_id=run["id"])["data"]["task_runs"][0]
    got = call(ops, "get_task_run", task_run_id=task_run["id"])["data"]
    assert got["task_run"]["id"] == task_run["id"] and got["task_run"]["state"]["type"] == "Failed"
    assert "cracked" in got["task_run"]["state"]["message"]
    assert any("about to crack" in l["message"] for l in got["logs"])
    assert call(ops, "get_task_run", task_run_id=999_999)["isError"]


def test_delete_variable(ops):
    call(ops, "set_variable", name="region", value="eu")
    assert [v["name"] for v in call(ops, "list_variables")["data"]["variables"]] == ["region"]
    assert call(ops, "delete_variable", name="region")["data"] == {"deleted": True, "name": "region"}
    assert call(ops, "list_variables")["data"]["variables"] == []
    gone = call(ops, "delete_variable", name="region")
    assert gone["isError"] and "not found" in gone["data"]
    assert tool_map(ops)["delete_variable"]["annotations"] == {"readOnlyHint": False, "destructiveHint": True}


def _skill_body():
    from cereyan.cli import skill_text

    return skill_text().partition("\n---\n")[2].lstrip()


def _words(text):
    import re

    return set(re.findall(r"[a-z]+(?:_[a-z]+)*", text))


# Words of a response that the snapshot does not record, because the list that holds them was
# empty when it was taken (the queue), or that are values rather than keys.
_FIELD_WORDS = {"can_start", "max_concurrent"}


def _known_names(srv):
    """Every tool this server lists, and every argument and response field of any tool."""
    with open(SNAPSHOT) as fh:
        snapshot = json.load(fh)
    known = set(tool_map(srv)) | _FIELD_WORDS
    for tool in snapshot["tools"]:
        known |= set(tool["inputSchema"].get("properties") or {})
    for variants in snapshot["response_keys"].values():
        for shape in variants.values():
            known |= set(shape["keys"])
            for fields in (shape.get("items") or {}).values():
                known |= set(fields)
    return known


def _unknown_names(text, known):
    """The snake_case names in `text` that are no tool, argument or response field."""
    import re

    return sorted({w for w in re.findall(r"(?<![\w.])[a-z]+(?:_[a-z]+)+(?![\w(])", text) if w not in known})


def test_the_guide_is_the_shipped_skill(agent):
    listed = rpc(agent, "resources/list")[1]["result"]["resources"]
    assert [r["uri"] for r in listed] == ["cereyan://guide"] and listed[0]["name"] and listed[0]["description"]
    contents = rpc(agent, "resources/read", {"uri": "cereyan://guide"})[1]["result"]["contents"][0]
    assert contents["mimeType"] == "text/markdown" and contents["uri"] == "cereyan://guide"
    assert contents["text"] == _skill_body() and contents["text"].startswith("# Operate cereyan")
    assert rpc(agent, "resources/read", {"uri": "cereyan://nope"})[1]["error"]["code"] == -32002


def test_instructions_orient_the_assistant(agent):
    instructions = rpc(agent, "initialize", {"clientInfo": {"name": "x"}})[1]["result"]["instructions"]
    assert len(instructions) <= 1200
    for name in ["cereyan://guide", "get_run", "explain_failure", "queue_status", "rerun_run", "backfill", "list_schedules", "list_waiting_runs"]:
        assert name in instructions, name
    assert "read-only" in instructions and "endpoint is read-only" not in instructions


def test_prompts_name_the_tool_that_does_the_job(agent):
    prompts = rpc(agent, "prompts/list")[1]["result"]["prompts"]
    assert [p["name"] for p in prompts] == ["diagnose_run", "unstick_run", "health_check", "plan_backfill"]
    unstick = next(p for p in prompts if p["name"] == "unstick_run")
    assert unstick["arguments"] == [{"name": "run_id", "description": "The run id", "required": True}]

    def text(name, **arguments):
        return rpc(agent, "prompts/get", {"name": name, "arguments": arguments})[1]["result"]["messages"][0]["content"]["text"]

    diagnose = text("diagnose_run", run_id="7")
    assert "explain_failure" in diagnose and "rerun_run" in diagnose and "run_flow" not in diagnose
    stuck = text("unstick_run", run_id="7")
    assert "Run 7 " in stuck
    for name in ["get_run", "queue_status", "list_waiting_runs", "server_health"]:
        assert name in stuck, name


def test_guidance_names_only_what_exists(agent):
    from cereyan.cli import skill_text

    known = _known_names(agent)
    tools = set(tool_map(agent))
    texts = {"skill": skill_text(), "instructions": rpc(agent, "initialize", {"clientInfo": {"name": "x"}})[1]["result"]["instructions"]}
    for prompt in rpc(agent, "prompts/list")[1]["result"]["prompts"]:
        arguments = {a["name"]: "1" for a in prompt["arguments"]}
        got = rpc(agent, "prompts/get", {"name": prompt["name"], "arguments": arguments})
        texts[f"prompt {prompt['name']}"] = got[1]["result"]["messages"][0]["content"]["text"]
    for where, body in texts.items():
        assert _unknown_names(body, known) == [], where
    # The skill covers the tools an assistant reaches for most; none of these may drop out of it.
    assert {"explain_failure", "queue_status", "rerun_run", "run_flow", "backfill", "list_waiting_runs", "resume_run", "send_message", "list_schedules"} <= tools & _words(texts["skill"])
    # A misspelt tool name is caught.
    assert _unknown_names(texts["skill"].replace("explain_failure", "explain_failur"), known) == ["explain_failur"]
