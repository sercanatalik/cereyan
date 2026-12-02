# Configuration

Cereyan reads `cereyan.toml` from the served directory, a handful of environment variables, and the CLI flags. The keys are validated in `python/cereyan/config.py`; unknown keys produce a warning at startup naming the key. A `[store]` table is an error: the home is set by `--home` or `CEREYAN_HOME` only.

## `cereyan.toml`

```toml
[server]
host = "127.0.0.1"
port = 4200
base_path = "/cereyan"        # optional: serve everything under this URL path
token = "change-me"           # optional: require Authorization: Bearer on the API
socket = "/tmp/cereyan.sock"  # optional: also listen on a Unix socket (Unix only)
max_engines = 8
warm_engines = 12             # optional: default one per project, at most twice the CPUs
engine_scope = "project"      # optional: "module" keeps an engine per flow module
engine_max_runs = 100
cancel_grace_secs = 10
open_browser = true

[defaults]
catchup = "skip"
crash_retries = 5
retain_days = 30
retain_runs_days = 0          # optional: delete terminal runs older than this; 0 keeps them
retain_failed_runs_days = 0   # optional: a longer horizon for Failed and Crashed runs
keep_last_runs_per_flow = 10  # never delete a flow's newest runs
backup_every = 0              # optional: hours between scheduled copies; 0 is off
backup_keep = 7               # scheduled copies kept
retain_checkpoints_days = 7   # task checkpoints kept after a run ends; 0 keeps them

[resources]
db = 4
gpu = 1

[email]
host = "smtp.example.com"
port = 587
tls = "starttls"   # none, starttls, tls
username = "..."
password = "..."
from = "cereyan@example.com"

[ui]
title = "Data Platform"   # optional: shown in the top bar and the browser tab
```

### `[server]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | string | `127.0.0.1` | Bind address. Bound to a non-loopback address without a token, the server generates one into `<home>/token` and requires it, unless `allow_unauthenticated` is set. |
| `port` | integer | `4200` | TCP port; `0` picks a free port. |
| `base_path` | string | the root | URL path the TCP listener serves the UI, the API, `/mcp`, and custom routes under, for example `/cereyan`. Segments are letters, digits, `-`, `_`, `.`, or `~`. `/` and the bare base path redirect to `{base_path}/`; other paths outside it answer 404. The Unix socket stays at the root. |
| `token` | string | unset | API token required on every `/api/*` route except `/api/health`, and on `/mcp`. Unset beyond loopback, the server generates one; see `host`. |
| `socket` | string | unset | Unix socket path served next to the TCP port; not available on Windows. |
| `enable_auth` | boolean | `false` | Validate credentials with the registered `@app.authenticator`. The server refuses to start when it is true and none is registered. |
| `auth_cookie` | string | unset | Cookie the authenticator reads the credential from when there is no `Authorization: Bearer` header. `cereyan_token` is reserved. |
| `auth_scope` | string | `api` | `api` checks `/api/*` except `/api/health`, and `/mcp`; `all` checks every path except `/api/health`, the UI and custom routes included, and needs `enable_auth`. |
| `login_url` | string | unset | Sign-in page linked from 401 responses and the UI: an `http` or `https` URL, or a path starting with `/`. |
| `allowed_hosts` | array of strings | `[]` | Host names the server answers to and accepts browser pages from, beside IP addresses, `localhost`, and `host`. A request whose `Host` names another host, or whose `Origin` is neither the server's own nor a listed host, answers 403. Entries are host names or IP addresses, without a scheme or port. |
| `allow_unauthenticated` | boolean | `false` | Serve without a token when bound beyond loopback instead of generating one. The server warns at start, reports `exposed: true`, and the UI shows a banner. No effect with a token or `enable_auth`, or on loopback. |
| `mcp_read_only` | boolean | `false` | List and allow only MCP tools that change nothing; every other tool call answers an error. The REST API and the UI are unaffected. |
| `metrics_public` | boolean | `false` | Serve `GET /api/metrics` without a token, as `/api/health`. The host and origin checks still apply. |
| `public_url` | string | unset | The address people reach the UI at, such as `https://cereyan.example.com`; the base of `{{ run.url }}` in rule templates and webhook presets. Unset, the server's own address is used. |
| `max_engines` | integer | 1 | Processors: runs that may execute at once. Above the CPU count is allowed, with a warning, for runs that mostly wait. The Queue page writes it. |
| `warm_engines` | integer | one per project, at most twice the CPUs | Engine processes kept warm, idle or busy; never fewer than `max_engines`. The default is also never fewer than `max_engines` plus one for each flow declared `holds_processor=False`, and in module scope it counts one per module. The Queue page writes it. |
| `engine_scope` | string | `"project"` | What a warm engine serves: `"project"`, every module of its directory, imported before each module's first run, or `"module"`, one flow module, for modules that must not share a process. `--engine-scope` overrides it. See [Engines that serve a whole project](../concepts/engines-and-home.md#engines-that-serve-a-whole-project). |
| `engine_max_runs` | integer | `100` | Runs an engine executes before it is recycled. |
| `cancel_grace_secs` | integer | `10` | Seconds between SIGTERM and SIGKILL when cancelling a run. |
| `open_browser` | boolean | `true` | Open the UI when the server starts. |

### `[defaults]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `catchup` | string | `skip` | Catch-up policy for schedules that do not set one: `skip`, `latest`, or `all`. |
| `crash_retries` | integer | `5` | Reruns of a crashed run before it is marked Failed. |
| `retain_days` | integer | `30` | Days of logs and events kept by retention. |
| `retain_runs_days` | integer | `0` | Days after which a Completed, Failed, Cancelled, or Crashed run is deleted with its task runs, logs, events, and artifacts; `0` keeps runs forever. Running runs and runs of a live backfill are never deleted. |
| `retain_failed_runs_days` | integer | `0` | The horizon for Failed and Crashed runs; `0` uses `retain_runs_days`. |
| `keep_last_runs_per_flow` | integer | `10` | Each flow's newest finished runs that retention never deletes, whatever their age. |
| `backup_every` | integer | `0` | Hours between scheduled copies of the database, written to `<home>/backups/`; `0` is off. |
| `backup_keep` | integer | `7` | Scheduled and on-demand copies kept; older `db-*.sqlite` files are deleted. |
| `retain_checkpoints_days` | integer | `7` | Days a task's checkpoint (its stored result, replayed by a crash rerun or a resume) is kept after its run ends; `0` keeps them. |

### `[resources]`

Each key is a resource name and its value the total, for example `db = 4`. A key with `*` is a pattern total for every rendered name it matches (`"api:*" = 1` gives `api:acme` and `api:globex` one slot each), and `"tag:gpu" = 1` limits every run tagged `gpu`. Resources are shared by every project on the machine. See [Keyed resources](../guides/resources-and-overlap.md#keyed-resources).

### `[email]`

| Key | Type | Meaning |
|---|---|---|
| `host`, `port` | string, integer | SMTP server; `host` is required. |
| `tls` | string | `none`, `starttls`, or `tls`. |
| `username`, `password` | string | SMTP credentials. |
| `from` | string | Sender address; required. |

### `[ui]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `title` | string | `cereyan` | Name shown next to the mark in the top bar, cut to 240 px with an ellipsis, and in full as the browser tab title. It is trimmed and may have at most 80 characters and no control characters; an invalid title logs a warning at startup and `cereyan` shows instead. |

### `[agents]`

What an [agent defined in the UI](../concepts/agents.md) may start or reach, and how much all agents may spend. Absent or empty lists allow nothing from the UI.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `mcp_commands` | array of strings | `[]` | Executables a stdio MCP server attached to an agent may start, such as `npx` or `uvx`, matched on the executable; arguments stay free. A definition naming another command is refused when saved, and an existing agent is disabled rather than run when the command leaves the list. |
| `mcp_urls` | array of strings | `[]` | URL patterns an HTTP MCP server may use, with `*` standing for any part of a host segment (`https://*.internal.example.com/mcp`), and `self` for the server's own MCP tools. |
| `cost_per_day` | number | `0` | A cap on the estimated cost of all agent runs in a UTC day, in dollars. When today's runs reach it, a new agent run fails at start naming the cap; `0` means no cap. |

The Settings page (`PATCH /api/settings`) updates resource totals, retention, the crash retry default, and the UI title and writes them back to `cereyan.toml`. Writing back rewrites the file, so comments in it are not kept. A server with no served directory has no file to write: a title saved there lasts until the server restarts.

The Settings page's Environment tab (`GET /api/settings/environment`) lists every setting in effect with where its value came from, following the precedence below: the flag, the environment variable, `app.serve()`, `cereyan.toml`, an edit in Settings, or the default. It shows `cereyan.toml` with `[server] token` and `[email] password` replaced, and never sends either value.

## Precedence

| Setting | Order, highest first |
|---|---|
| Home | `--home`, `CEREYAN_HOME`, `~/.cereyan` |
| Host and port | `--host`/`--port`, `CEREYAN_HOST`/`CEREYAN_PORT`, `app.serve(host, port)`, `[server]`, `127.0.0.1:4200` |
| Base path | `--base-path`, `CEREYAN_BASE_PATH`, `app.serve(base_path=)`, `[server] base_path`, the root |
| Token | `--token`, `CEREYAN_TOKEN`, `app.serve(token=)`, `[server] token` |
| Socket | `--socket`, `CEREYAN_SOCKET`, `app.serve(socket=)`, `[server] socket` |
| `enable_auth` | `--enable-auth`, `CEREYAN_ENABLE_AUTH`, `app.serve(enable_auth=)`, `[server] enable_auth`, `false` |
| `auth_cookie`, `auth_scope`, `login_url` | `--auth-cookie`/`--auth-scope`/`--login-url`, `CEREYAN_AUTH_COOKIE`/`CEREYAN_AUTH_SCOPE`/`CEREYAN_LOGIN_URL`, the same-named `app.serve()` arguments, `[server]` |
| `allowed_hosts` | `--allowed-host` (repeatable), `CEREYAN_ALLOWED_HOSTS` (comma-separated), `app.serve(allowed_hosts=)`, `[server] allowed_hosts`, empty; the first that sets it wins whole |
| `allow_unauthenticated` | `--allow-unauthenticated`, `CEREYAN_ALLOW_UNAUTHENTICATED`, `app.serve(allow_unauthenticated=)`, `[server] allow_unauthenticated`, `false` |
| `mcp_read_only` | `--mcp-read-only`, `CEREYAN_MCP_READ_ONLY`, `app.serve(mcp_read_only=)`, `[server] mcp_read_only`, `false` |
| `metrics_public` | `--metrics-public`, `CEREYAN_METRICS_PUBLIC`, `app.serve(metrics_public=)`, `[server] metrics_public`, `false` |
| `public_url` | `--public-url`, `CEREYAN_PUBLIC_URL`, `app.serve(public_url=)`, `[server] public_url`, the server's own address |
| `crash_retries` | the flow decorator, `[defaults]`, `--crash-retries`, `5` |

## Environment variables

| Variable | Meaning |
|---|---|
| `CEREYAN_HOME` | Runtime home directory. Engine children inherit it. |
| `CEREYAN_HOST`, `CEREYAN_PORT` | Server bind address. |
| `CEREYAN_BASE_PATH` | URL path to serve under. |
| `CEREYAN_TOKEN` | API token required by the server and sent by the CLI, the Python client, `cereyan mcp`, and engine children. |
| `CEREYAN_SOCKET` | Unix socket path served next to the TCP port. |
| `CEREYAN_ENABLE_AUTH` | `true`, `false`, `1`, `0`, `yes`, or `no`: call the registered authenticator. |
| `CEREYAN_AUTH_COOKIE`, `CEREYAN_AUTH_SCOPE`, `CEREYAN_LOGIN_URL` | The authenticator's cookie, the paths checked, and the sign-in page; as the `[server]` keys. |
| `CEREYAN_ALLOWED_HOSTS` | Comma-separated host names the server answers to; as `[server] allowed_hosts`. |
| `CEREYAN_ALLOW_UNAUTHENTICATED` | `true`, `false`, `1`, `0`, `yes`, or `no`: serve without a token beyond loopback; as `[server] allow_unauthenticated`. |
| `CEREYAN_MCP_READ_ONLY` | `true`, `false`, `1`, `0`, `yes`, or `no`: hide and refuse MCP tools that change state; as `[server] mcp_read_only`. |
| `CEREYAN_METRICS_PUBLIC` | `true`, `false`, `1`, `0`, `yes`, or `no`: serve `/api/metrics` without a token; as `[server] metrics_public`. |
| `CEREYAN_PUBLIC_URL` | The address people reach the UI at; as `[server] public_url`. |
| `CEREYAN_NO_BROWSER` | Do not open the UI on `serve`. |

Set by the server for its engine children, not for users: `CEREYAN_ENGINE_ID`. An engine child finds the server through the `url` in `server.json`, base path included; `CEREYAN_SERVER` overrides that URL for an engine started by hand. Two knobs exist for the test suite and benchmarks only: `CEREYAN_RETENTION_INTERVAL` (seconds between retention passes, default hourly) and `CEREYAN_FAST_CRASH_RERUN`.
