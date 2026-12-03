# How to use cereyan from an AI assistant

Cereyan has a built-in [MCP](https://modelcontextprotocol.io) server, so an assistant such as Claude Code or Claude Desktop can list flows, start runs, follow and diagnose them, backfill, manage schedules, answer a paused run's question, and send a waiting run a message. Nothing extra to install; it ships in the wheel and runs inside `cereyan serve`.

## Connect Claude Code or Claude Desktop

Hosts that speak stdio start `cereyan mcp`, which proxies every message to the running server. Add to the host's MCP configuration:

```json
{
  "mcpServers": {
    "cereyan": {
      "command": "cereyan",
      "args": ["mcp"],
      "env": {"CEREYAN_TOKEN": "your-token"}
    }
  }
}
```

For Claude Code that is `claude mcp add cereyan -- cereyan mcp` or the same block in `.mcp.json`; for Claude Desktop the block goes in `claude_desktop_config.json`. Then run [`cereyan skill install`](#give-the-agent-the-skill-and-the-docs) so the assistant has the operating guide. `cereyan mcp` finds the server through `server.json` in the runtime home, and `--url` and `--socket` override it. The API token comes from `CEREYAN_TOKEN`, as in the block above; `--token` is a global flag, so on the command line it goes before the subcommand (`cereyan --token <token> mcp`, not `cereyan mcp --token <token>`). With a Unix socket and no token the proxy connects over the socket. Start `cereyan serve` first; the proxy reports an error to the host when no server is running.

## Connect over HTTP

Web agents and custom clients use Streamable HTTP: `POST /mcp` with one JSON-RPC message per request, `Content-Type: application/json` (any other type answers 415), and `Authorization: Bearer <token>` when the server has a token. A client running in a web page on another origin also needs that page's host in [`allowed_hosts`](secure-the-server.md#reach-the-server-under-another-name). `initialize` returns an `Mcp-Session-Id` header to send on later requests; `DELETE /mcp` ends the session.

```{.python fixture:served}
import json, urllib.request

session = {}

def rpc(method, params=None, *, notification=False):
    msg = {"jsonrpc": "2.0", "method": method, "params": params or {}}
    if not notification:
        msg["id"] = 1
    headers = {"content-type": "application/json", **session}
    req = urllib.request.Request(served.url + "/mcp", data=json.dumps(msg).encode(), headers=headers, method="POST")
    with urllib.request.urlopen(req) as resp:
        if resp.headers.get("Mcp-Session-Id"):
            session["Mcp-Session-Id"] = resp.headers["Mcp-Session-Id"]
        raw = resp.read()
    return json.loads(raw) if raw else None

rpc("initialize", {"protocolVersion": "2025-06-18", "clientInfo": {"name": "docs-example", "version": "1"}, "capabilities": {}})
rpc("notifications/initialized", notification=True)
tools = {t["name"] for t in rpc("tools/list")["result"]["tools"]}
assert {"list_flows", "run_flow", "explain_failure", "resume_run"} <= tools
```

## What the agent can do

The tool set is curated rather than a mirror of the HTTP API.

| To | Tools |
|---|---|
| See what exists | `list_flows`, `get_flow_source`, `flow_dependencies`, `check_flows` |
| Follow work | `list_runs`, `get_run`, `run_logs`, `list_events`, `list_artifacts` |
| Diagnose | `explain_failure`, `get_task_run`, `compare_runs`, `queue_status`, `server_health`, `list_resources`, `list_workers` |
| Start and stop work | `run_flow`, `rerun_run`, `cancel_run`, `backfill`, `list_backfills`, `get_backfill`, `cancel_backfill` |
| Answer paused runs | `list_waiting_runs`, `resume_run`, `send_message` |
| Manage schedules | `list_schedules`, `create_schedule`, `edit_schedule`, `delete_schedule`, `pause_schedule`, `resume_schedule`, `list_upcoming_runs`, `skip_schedule_fires`, `unskip_schedule_fire`, `run_schedule_now`, `pause_scheduler`, `resume_scheduler` |
| Rules, events and variables | `list_rules`, `list_rule_firings`, `emit_event`, `list_variables`, `set_variable`, `delete_variable` |

Every description states its effect, and every tool carries the MCP `readOnlyHint` and `destructiveHint` annotations so a client can gate approval on them. `backfill` dry-runs unless told otherwise, `list_variables` never returns a secret's value, `get_flow_source` reads only from the flow's own source directory, `check_flows` runs [`cereyan check`](test-a-pipeline.md#check-the-directory-before-serving) on the served directory in a child process, `emit_event` records custom events only and refuses a name under a prefix the engine owns, such as `run.`, and rule creation is not exposed. A list that returns `next_cursor` takes it back as `cursor`, and `run_logs` with `order: "desc"` reads a long log from its end. Each argument's type, default, and range, and the keys every tool returns, are on the [MCP reference](../reference/mcp.md) page.

A flow can publish itself as a tool: `@flow(mcp_tool=True)` lists it as `flow__<project>__<name>` with the flow's parameters as the tool's arguments, so an agent starts it without knowing `run_flow`. Nothing else changes; the run is the same run.

Schedules are the one place where an agent has less room than the flow page: an edit to a schedule that was declared in code lasts until the server restarts, when the declaration applies again, and the result says so; deleting such a schedule is refused, because the declaration would recreate it at the next restart. See [Schedules](../concepts/schedules.md).

Two resource templates, `cereyan://runs/{id}/logs` and `cereyan://runs/{id}/artifacts`, expose a run's logs and artifacts as JSON — they are listed by `resources/templates/list`, not `resources/list`. Four prompts steer common tasks: `diagnose_run` tells the model to call `explain_failure` and summarise the cause, `unstick_run` works out why a run is not starting or not progressing, `health_check` walks `server_health`, the failed and crashed runs, and the schedules, and `plan_backfill` dry-runs a backfill and creates it only after reviewing the count.

## Know what the agent did

Runs created through MCP record `created_by = mcp:<client name>` from the `initialize` handshake, so the Runs page, the events feed, and `list_runs` show which agent started what. Filter the Runs page by that value to audit agent activity.

## Authentication and safety

MCP uses the API token or the Unix socket; there is no second permission model. Anyone holding the token, or a local user on the socket, can do through MCP what the API allows, including starting work. Give an agent the socket rather than the token when it runs on the same machine, and see [Secure the server](secure-the-server.md).

To hand an agent a server it can only look at, start the server read-only:

```toml
[server]
mcp_read_only = true
```

Or `--mcp-read-only`, `CEREYAN_MCP_READ_ONLY`, or `app.serve(mcp_read_only=True)`. `tools/list` then returns only the tools whose `readOnlyHint` is true (flow tools included in what is hidden), any other tool call answers an error naming read-only mode, and the `initialize` instructions say so. The REST API and the UI are unaffected; to offer both an agent that reads and one that acts, run a second server on the same home and another port.

## Let the agent answer questions and send messages

A flow paused with `wait_for_input` shows its question in `get_run`; the agent answers with `resume_run`. A flow paused on `receive(topic)` shows the topic instead, and the agent sends the payload with `send_message`. `list_waiting_runs` returns every paused run with its prompt or topic, so an agent can find the ones it owns. Combine this with a proactive rule on `run.paused` so a human is paged when neither an agent nor a person has answered in time. See [Pause a run for approval](human-approval.md) and [Send a message to a running flow](messages.md).

## Give the agent the skill and the docs

Cereyan ships an operating skill, `cereyan-operate`: what each run state means and which tool acts on it, diagnosing a failed run or one that is not starting, rerunning, backfilling, schedules, and paused runs. Install it where the host looks for skills:

```bash
cereyan skill install   # .claude/skills/cereyan-operate/SKILL.md; --dir chooses another skills directory
```

A skill file you have edited is left alone unless you pass `--force`; `cereyan skill show` prints the shipped text. A host without skills reads the same guide from the server as the MCP resource `cereyan://guide`, which the `initialize` instructions point to. For writing flows, the whole site is available as one file at [llms-full.txt](https://sercanatalik.github.io/cereyan/llms-full.txt), with [llms.txt](https://sercanatalik.github.io/cereyan/llms.txt) as the index.

Related: [MCP tools, resources and prompts](../reference/mcp.md), the [agent diagnosis example](../examples/agent_diagnosis.md).
