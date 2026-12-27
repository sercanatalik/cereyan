# Engines and the home directory

```python
from cereyan import flow

@flow(isolated=True)
def heavy() -> str:
    return "fresh process every time"

assert heavy.options["isolated"]
```

Cereyan has two execution paths that write the same store with the same rules.

```
offline                              served
───────                              ──────
python pipeline.py                   cereyan serve dir/
  │ runs in-process                    │ imports every module under dir/
  │ writes db.sqlite directly          ├── HTTP API + UI + MCP
  │ under an OS advisory lock          ├── scheduler (timer heap)
  ▼                                    ├── rules engine
db.sqlite                              └── supervisor ──▶ engine processes
  ▲                                                        (one module each, warm,
  └─── while a server holds the lock, a script hands ────── report over loopback HTTP)
       its run to the server and streams the logs back
```

## The offline path

`python pipeline.py` and `cereyan run` execute the flow in the current process and write runs, task runs, logs, events, and artifacts straight into `db.sqlite`, holding `db.lock` while they do. Nothing else needs to run. Task runs and log lines are written in batches, as an engine reports them: everything is in the database before the run changes state and before the flow returns, and the start of a `once` task is there before its body runs. A script that is killed loses at most the last batch of task history; the tasks in it run again on a rerun. If a server holds the lock, the script cannot take it; it reads `server.json`, submits the run to the server with the module and directory to import, and streams the logs back to the terminal until the run ends. That handoff works across projects, so a script in one directory can run through a server started in another.

## The served path

`cereyan serve dir/` is one process hosting the HTTP API, the UI, the scheduler, the rules engine, the MCP endpoint, and the **supervisor**, which keeps a warm pool of **engine** child processes.

- Each engine serves one project: every Python module that imports from one directory. It imports a module before that module's first run, keeps it, and executes runs one at a time. Because each import happens once, module-level state — an HTTP client and its connection pool, a warmed cache — is shared by every run of that module the engine serves; see [fetching from an HTTP API](../guides/fetch-from-an-api.md). Engines are keyed by `source_dir`, the directory the modules import from (the served directory, for a flow in a sub-folder); with `engine_scope = "module"` they are keyed by `(source_dir, module)` and each serves [one module](#engines-that-serve-a-whole-project). Two numbers size the pool: **processors** (`max_engines`, default 1) cap the runs executing at once, and **warm engines** (`warm_engines`) cap the engine processes kept ready, idle or busy. Warm engines default to one per project (one per module in module scope), at most twice the CPU count, and never fewer than the processors plus one for each flow declared `holds_processor=False`.
- An engine is recycled after `engine_max_runs` runs (default 100) or when a module it has run changes, so edits are picked up without restarting the server. `@flow(isolated=True)` gives every run of that flow a fresh process, terminated afterwards.
- Engines report task-run transitions and logs in batches every 100 milliseconds (immediately on flow-level transitions) over one keep-alive connection, and heartbeat every five seconds per active run. A run that has executed for a quarter of a second also keeps one request open, which the server answers as soon as the run must stop, so a cancel does not wait for a heartbeat. Three missed heartbeats and a dead PID mark the run `Crashed`; it is rerun up to `crash_retries` times.
- Cancelling a run that is still in line ends it at once. Cancelling a run an engine holds, from the moment the engine takes it, moves it to `Cancelling`, tells the engine, waits `cancel_grace_secs`, sends SIGTERM, waits again, then SIGKILL, each to the engine's whole process group, so a program the run started is [stopped with it](../guides/retries-timeouts-crashes.md#stop-the-programs-a-run-started). The engine raises `KeyboardInterrupt` in the flow so it can clean up. It reaches Python code and `time.sleep` on every platform; on Windows it cannot reach most blocking I/O, so a flow waiting there runs until the supervisor ends the process, which Windows does abruptly in place of SIGTERM. An engine also stops a run the server ended some other way, just as soon, and counts as busy until it asks for work again.
- Engines survive a server restart: on start the supervisor adopts runs whose engine PID is still alive and waits for the engine to reconnect; runs whose engine is gone are marked `Crashed` with the reason.
- Stopping the server ends its engines. While shutting down it answers every waiting engine with an instruction to exit, then signals any that were between requests; an engine executing a run is left running so a restarted server can adopt it. An engine that loses its server without being told to stop — a kill, a crash — exits by itself: about thirty seconds when the server refuses connections outright, and within forty in the worst case, since it can only notice between requests and a request waits that long before giving up. One exception: an engine still reporting a run it has just finished keeps trying for up to ten minutes, so that a server restarted in the meantime records the outcome rather than seeing a crash.
- A module that fails to import fails its own runs: the error line is the run's message, the traceback is in its details, and the module's flows show the error in the API and the UI. The engine keeps serving the project's other modules.

## Processors and the queue

Every run the server starts waits in one queue, whatever made it: a schedule, a rule, the API, an agent, a backfill. In what follows, *module* stands for what one engine serves: a whole project by default, so the rules about several modules matter when a server serves several projects, or in module scope. A free engine takes the first run in line that can start, ordered by priority and then by how long it has waited. A run blocked by a resource or a cap is passed by later runs that can start, and the Queue page says so. When the first run that can start belongs to a module with no free engine and the pool is full, a free engine of another module exits to make room rather than take a later run of its own module, so a deep backfill of one module cannot hold up another.

With more modules than processors, an engine whose module has a run waiting stays warm until a processor frees, rather than being stopped and started again. A free processor goes to the run first in line: an engine does not take a later run of its own while an earlier run of another module has an idle engine waiting for the same processor. A module with several runs that can execute at once gets more than one engine, but never more than there are processors.

When warm engines run out, the server keeps the pool turning over without wasting starts:

- Every module with work gets its first engine before any gets a second, in line order.
- A new engine has paid for its Python start and the import of its module, so it runs a run of its own module before it can give up its slot, and it is never chosen to make room for another module.
- An engine gives up its slot only for a module that has no engine at all, and the one asked to exit is a duplicate of a module that has another before any module's only engine, then the one idle longest, at most one per pass.
- Every engine that leaves the pool is waited on, so none is left behind as a zombie process. One that has not exited 10 seconds after leaving is killed, unless it asked for work again because the instruction to exit never reached it.
- If engine processes cannot be started, for example because the machine has hit its process limit, the server waits before trying again, doubling the wait up to a minute, and `GET /api/health` reports the server unhealthy until a start succeeds, or for two minutes after the last failure once nothing is left to start.

A long-running flow holds an engine for as long as its run lasts, so warm engines fewer than the runs that execute at once, or fewer than the projects with work, trade throughput for starts. A flow that holds a run open but mostly waits, such as a stream watcher, can say `@flow(holds_processor=False)`: its runs execute without taking a processor, so they do not crowd out other work, but each still needs a warm engine, which is why the default adds one for each such flow. Keep it to flows that wait; CPU-heavy work marked this way oversubscribes the CPUs. Set `CEREYAN_LOG=debug` to log every engine exit with its reason (`evicted`, `yielded`, `max_runs`, `stale_module`, `over_capacity`, `worker_offline`, `shutdown`, `resetting`). A module whose engines give up their processor more than 10 times in a minute is logged without it.

The Queue page shows both numbers and changes them: processors, or `PATCH /api/settings {"max_engines": n}`, and warm engines, or `PATCH /api/settings {"warm_engines": n}`. Each applies at once and is written under `[server]` in `cereyan.toml`. Removing a processor stops nothing: runs executing above the new count finish, and the next run waits for a free processor. Removing a warm engine asks an idle one to exit, or marks a busy one *draining*: it finishes its run, then exits. Processors may go above the machine's CPU count, for runs that mostly wait on a subprocess, the network or a database; the server warns when they do, at startup and when they are raised, and the Queue page shows the count in amber, since runs that compute then share CPUs. For a flow that always waits, `holds_processor=False` is the narrower tool, and concurrent tasks inside a run add parallelism without more processors. Warm engines have no hard cap; above twice the CPU count the server warns, since each one is a Python process (watch `cereyan_engines_resident_bytes`).

### Engines that serve a whole project

An engine serves every module of its directory: it imports a module the first time it is given a run of it and keeps it imported, so module-level state is shared by the runs of that module. The number of warm engines follows how many runs execute at once, not how many files the flows are in, and the default `warm_engines` counts the directory once. Nine small modules that run in turn keep one engine, and a module's first run starts in about a millisecond, since no process has to start for it.

The modules share a process. A module that changes process-wide state, such as logging configuration, environment variables or signal handlers, or that leaks memory, affects the others: mark that module's flows `isolated=True`, or set `engine_scope = "module"` under `[server]` (or `--engine-scope module`). In module scope an engine serves one module, as every engine did before 4.0: a project spread over many small flow files then keeps an engine, and a Python process of about 31 MB, for each, and a module's first run waits about 40 ms for its engine to start. A module that fails to import fails its own runs with the traceback, and the engine keeps serving the rest. An edit to any module the server has run retires the project's engines; in module scope an edit retires that module's. Isolated flows still start an engine per run. Engines list `*` as the module they have loaded. Workers start project-scoped engines too.

![The Queue page: the Capacity card with 4 processors of 18 CPUs and 2 warm engines in use of 4, each with add and remove buttons, a CPU gauge, two idle engine tiles that have the whole project loaded, shown as *, and two processors that start an engine when a run needs one](../images/queue.png)

The Settings page lists the engines with their PID, module, runs done, and current run.

## Watching the pool

`GET /api/engines`, and `cereyan engines ls` in a terminal, list every engine with its status (`starting`, `idle`, `running`, `draining`, or `exiting` once told to make room), host and slot, runs done, current run, how long it has been idle, and the reason it was told to exit. They also list engine processes that have left the pool and are not reaped yet, which should only ever be momentary, and counters since the server started: engines started, failed starts, exits by reason, processes reaped and killed, and runs an engine let go of before they ended. The same engine fields appear in `GET /api/server` and the MCP `server_health` tool.

`GET /api/metrics` exposes these for Prometheus: `cereyan_engine_spawns_total`, `cereyan_engine_spawn_failures_total`, `cereyan_engine_exits_total{reason}`, `cereyan_engines_reaped_total`, `cereyan_engines_killed_total`, `cereyan_engines_retiring`, `cereyan_engines_resident_bytes` (the engines' resident memory, on Linux and macOS), `cereyan_runs_let_go_total{outcome}`, and for late runs `cereyan_runs_late` and `cereyan_runs_late_oldest_seconds`. Each is read from counters or memory the server already keeps, never the database, so scraping does not slow dispatch. Two alerts catch the failures these were added for:

```yaml
groups:
  - name: cereyan
    rules:
      # Engines are started and discarded instead of running: the pool is smaller
      # than the modules with work. Raise warm_engines.
      - alert: CereyanEngineChurn
        expr: rate(cereyan_engine_exits_total{reason=~"evicted|yielded"}[5m]) > 0.2
        for: 10m
      # Runs are not starting: engines are busy, blocked or cannot be started.
      - alert: CereyanLateRunBacklog
        expr: cereyan_runs_late_oldest_seconds > 900
        for: 5m
      # An engine asked for work without finishing its run. The run was queued
      # again or ended as a crash, and the server log names it: worth a report.
      - alert: CereyanRunLetGo
        expr: increase(cereyan_runs_let_go_total[1h]) > 0
```

A run is with one engine at a time. If an engine asks for work while the server still has an unfinished run on it, the server does not leave the run as it is: a run that never started goes back in line once, and a run that had started, or is let go twice, ends `Crashed` so the flow's crash reruns apply. Both are counted in `runs_let_go` and logged, and on a healthy server the count stays at 0.

`cereyan_warm_engines_max` and `cereyan_processors_busy` report the two budgets, and `GET /api/engines` marks a run that holds no processor with `holds_processor: false`. A run that could start but has no engine is marked waiting, with reason `no free processor` or `no warm engine`. When the served flows need more engines than there are warm engines (more projects, or in module scope more modules), `cereyan serve` prints a warning at startup naming both numbers, and `cereyan check` reports it from `[server] warm_engines` in `cereyan.toml` or the default.

## Workers on other machines

`cereyan worker --host URL` on another machine adds that machine's processors to the same queue. The worker imports its own checkout of the project, registers the flows it can run with a fingerprint of each module, and starts engines when the server asks. Those engines take runs over the same protocol as the server's own: a run goes to a worker only when the server's processors are full, the flow does not say `runs_on="server"`, and the worker's code for the module matches the server's. Results, checkpoints and secrets stay on the server; the worker's engines never open a store of their own. The **Queue › Workers** tab lists every worker with its status, host, processors, and the runs it executed. See [Run across machines](../guides/run-across-machines.md).

## The home directory

One runtime home per machine holds everything: `db.sqlite`, `db.lock`, `server.json` while a server runs, `secret.key` once a secret exists, `token` once a server bound beyond loopback has generated its API token, and `storage/` for persisted results and the checkpoints too large to keep in the database. Only the account that created it can read it, which is what protects the store and the key alike. It resolves from `--home`, then `CEREYAN_HOME`, then `~/.cereyan`; `cereyan.toml` cannot move it, so a repository can never point the store elsewhere. Engine children inherit it through `CEREYAN_HOME`.

Because the home is global, one server runs per machine and holds the advisory lock. History is a cache: losing `db.sqlite` loses the run list, not your data, which lives in your targets. A corrupted database is quarantined and a fresh one created.

## Performance shape

The store is SQLite in WAL mode with one writer thread that commits whatever has queued, a read pool, and an in-memory working set (active runs, counters, the schedule heap, resources, the rule index). Engine reports are serialised in Rust. The targets, such as 20k task transitions per second and a runs list under 10 ms at a million runs, are on the [Performance targets](../design/performance.md) page.

Related: [Run the server as a service](../guides/run-as-a-service.md), [Secure the server](../guides/secure-the-server.md), [Exit codes and the discovery file](../reference/exit-codes.md).
