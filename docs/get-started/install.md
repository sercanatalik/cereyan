# Install

```bash
pip install cereyan
```

Cereyan needs Python 3.11 or newer. The wheel is self-contained: it has no runtime dependencies and includes the Rust core and the web UI. Wheels are published for macOS (Apple silicon and Intel), Linux (x86_64 and aarch64, manylinux 2.28), and Windows (x86_64).

=== "pip"

    ```bash
    pip install cereyan
    ```

=== "uv"

    ```bash
    uv add cereyan
    ```

Check the install:

```bash
cereyan --help
python -c "import cereyan; print(cereyan.__version__)"
```

## Connect an AI assistant

The MCP server and the operating skill are in the wheel, so there is nothing more to install. With a server running (`cereyan serve .`):

```bash
claude mcp add cereyan -- cereyan mcp    # Claude Code; other hosts take the same command in their MCP configuration
cereyan skill install                    # writes .claude/skills/cereyan-operate/SKILL.md
```

Set `CEREYAN_TOKEN` in the host's configuration when the server requires a token. [Use cereyan from an AI assistant](../guides/ai-assistants.md) covers Claude Desktop, HTTP clients, what the assistant can do, and a read-only server.

## What gets created

The first run creates the runtime home, `~/.cereyan` by default, holding the SQLite database and, later, `server.json` while a server runs, `secret.key` once a secret variable exists, and `storage/` for persisted results. Set `CEREYAN_HOME` or pass `--home` to put it elsewhere; see [Engines and the home directory](../concepts/engines-and-home.md).

## Upgrade

```bash
pip install --upgrade cereyan
```

Cereyan 4 does not open a database written by 3.x or earlier, and does not convert one. Starting it on such a home fails with a message naming the file, and leaves the file as it was. To move to 4: stop the server, move `db.sqlite` (with `db.sqlite-wal` and `db.sqlite-shm`) out of the home or point `CEREYAN_HOME` at a new directory, and start the new version. Flows and the schedules declared in code register again on that start. Run history stays in the old file, and so does what existed only in the database: rules made in the UI, variables and secrets, agents, schedule edits and skips. Recreate those, or keep 3.x installed beside the old file to read them. Within the 4.x line, the first start of a newer version migrates the database in place, and a database from a newer version is refused with a request to upgrade. Read the changelog's *Upgrading from* list when the major version changes.

## Windows

The Unix socket listener and engine niceness are Unix-only options, rejected or ignored with a message. Windows cannot interrupt a flow blocked in most I/O calls; a flow running Python code or sleeping in `time.sleep` is interrupted as on Linux and macOS. Two behaviours are weaker there as a result:

| Behaviour | On Windows |
|---|---|
| A flow's `timeout_seconds` offline (`python pipeline.py`, `cereyan run`) while it is blocked in I/O | The run times out when the call returns. A served run is timed out by the server. |
| Cancelling a flow blocked in I/O | The engine is ended after the grace period rather than interrupted inside the flow, so `on_cancellation` hooks do not run. |

Everything else — the server, the UI, schedules, engines, rules, artifacts, variables, and the MCP server — works the same.

Next: the [Quickstart](quickstart.md).
