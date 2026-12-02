# Performance targets

These targets shaped the design (a Rust core, batched reporting, an in-memory working set) and are enforced by the benchmarks in CI. They are measured on a developer laptop; a small server does better.

| Operation | Target |
|---|---|
| Server start with 1M historical runs | under 200 ms |
| Task transitions ingested | 20k per second |
| Log lines ingested | 100k per second |
| Runs list query at 1M runs | under 10 ms |
| Schedule wake-up drift | under 50 ms |
| Backfill create of 10k runs | under 1 s |
| Warm-pool overhead, Scheduled to user code | under 5 ms |
| Counts endpoint | under 5 ms |
| Orchestration cost per completed task run | under 200 µs |
| Dispatch poll (`take_work`) with 10k queued runs across 4 modules | under 1 ms |

## Footprint

An engine serves every module of its project, so the engines a server keeps follow how many runs execute at once. With `engine_scope = "module"` it keeps one engine process for each module instead, and a project of many small modules spends memory on engines rather than on work. These numbers track both. They have a baseline but no target.

| Number | What it measures |
|---|---|
| `footprint_engines_9_modules`, `footprint_engines_9_modules_module` | Engines the server keeps once each of nine modules has run once, on four processors, by default and in module scope |
| `engine_cold_start_ms`, `engine_cold_start_ms_module` | Median time from creating a run to its start, for a module that has not run yet |
| `engine_rss_mb` | Median memory of one idle engine: proportional memory on Linux, resident memory elsewhere |

On an Apple silicon laptop the server keeps one engine of about 31 MB and a module's first run starts about 1.4 ms after it is created. In module scope it keeps nine, and a module's first run waits about 37 ms.

## What the targets do not cover

A review of 3.6.0 found that what remains to fix sits outside the targets above. These numbers have a baseline and no target: each waits for a change that sets out to move it.

| Number | What it measures | Baseline |
|---|---|---|
| `offline_task_cost_500_us`, `offline_task_cost_5000_us` | Cost per task of a flow run as a plain script, at 500 and at 5,000 tasks in one run | 41 µs and 43 µs |
| `task_run_cost_nockpt_us` | Cost per task run on an engine with `checkpoint=False` | 32 µs |
| `task_run_cost_rules_us` | Cost per task run with two rules defined that never fire: one on failed runs, one on every event with a condition | 71 µs |
| `schedule_cold_drift_ms` | Drift of a scheduled run whose module has not run yet | 6 ms (58 ms in module scope, where it waits for an engine to start) |
| `schedule_fanout_drift_ms` | Worst drift of 50 schedules due at one instant, on four processors | 64 ms |
| `server_start_history_ms` | Server start on 100k runs with task runs, logs and events | 17 ms |
| `server_rss_mb` | Server memory once its stream has carried more than 65,536 events | 222 MB |
| `ui_first_load_kb` | Bytes sent for the page and the scripts and stylesheets it names; the page opened loads a few kilobytes more | 186 KB |
| `flows_payload_kb`, `dashboard_poll_kb`, `log_view_20k_kb` | Bytes sent for the flows list, the dashboard's 500 newest runs, and 20,000 log lines read a page at a time | 1 KB, 16 KB, 126 KB |
| `run_summary_kb`, `log_tail_kb` | Bytes sent for a day's run summary, and for the last 200 lines of that log | 1.1 KB, 1.4 KB |

The baseline was taken on an Apple silicon laptop with the `pydantic-ai` extra installed and other work running beside it, so the times are on the slow side; the sizes are exact.

What they show:

- **Offline runs cost what an engine's do.** A script buffers its task runs and writes them as reports, as an engine does. Until 4.0 each task was six separate commits (about 440 µs), and the cost grew with the run, doubling between 500 and 5,000 tasks, because recording an event counted the run's task runs.
- **A rule costs only the events it names.** A rule on `run.failed` adds nothing to a task run (40 µs with or without it): names are matched before anything is read. A rule that names no event looks at every one, and a condition on it is evaluated each time, which is the 20 to 30 µs the benchmark's second rule adds. Until 4.0 every candidate event read its run and flow first, and the same two rules cost 350 µs.
- **Processors no longer wait on each other's commits.** Until 4.0 the 50 runs of the fan-out started four at a time, about 75 ms apart, and took 945 ms in all: the writer held each commit for a 5 ms window once two callers were writing, and a run makes about fifteen writes in a row. The same change took the task-run cost on an engine from 88 µs to 40 µs and task transitions from 34k to 76k a second.
- **Server start reads no history.** `server_start_history_ms` carries the 200 ms server-start target. Until 4.0 start counted every task run, and imported `pydantic-ai` when the extra was installed, which alone took about 200 ms; it measured 373 ms on this fixture.
- **The stream keeps its events as text.** It holds the last 16,384, each written once in the form it is sent. Until 4.0 it held 65,536 as parsed JSON, and the server stood at 458 MB after a wide run. What remains after one is mostly SQLite's page caches and the memory-mapped database, which stop growing at their limits.
- **Responses are compressed.** The sizes are what crosses the network, with brotli or gzip as the client accepts. Uncompressed, as everything was until 4.0, the first load was 1,002 KB, the dashboard's poll 345 KB, and 20,000 log lines 2,646 KB.

## How they are checked

`just bench` runs two suites:

- **Criterion benchmarks** in the Rust crates: the store's hot path (a transition on either table, and applying an engine report at three batch widths), bulk run creation and log append, a retention batch over logs and events with and without expired rows, the transition rules, matching, the stream payload built for every transition, and a dispatch poll against a 10k-run queue with half of it blocked.
- **The end-to-end benchmark** `benches/e2e.py`, which starts a server on a temporary home, generates its own fixtures (a million-run history, wide and log-heavy flows, a long backfill, an interval schedule), and measures each operation through the public API.

The end-to-end benchmark fails when a target is missed or when a number regresses more than 20 percent against the checked-in baseline for the platform, `benches/baseline.<platform>.json`. CI runs it on every push with `--quick`. When a regression is intentional, refresh the baseline in the same change with `just bench-baseline`. That rewrites every key, so read the table it prints before committing the result: a number that moved for a reason you have not established is not one to bless.

The two suites do different jobs. Only the end-to-end benchmark gates: it is the one with a checked-in baseline. Criterion keeps its baselines in `target/criterion/`, which is not committed, so it compares a run against the previous run on the same machine — what you want while you are changing the store, and no help at all in CI. A store regression small enough to hide inside end-to-end noise will not fail a build.

## What makes the numbers

- SQLite in WAL mode with `synchronous=NORMAL`, one writer thread, and a read pool, so reads never wait for writes. The writer commits what has queued without waiting for more: writes that arrive while a transaction commits share the next one.
- Integer rowids for joins and keyset pagination for every list endpoint, so the runs list costs the same at a million rows as at ten.
- An in-memory index of active runs, counters, the schedule heap, resources, and the rule index, so dispatch, counts, and matching do not query the database.
- Engines buffer transitions and logs in their embedded Rust core and report in batches serialised there; reports are accepted up to 64 MB and appended in one write per report. A flow run as a script buffers and applies reports the same way.
- A task result of up to 2 KiB is checkpointed in the database with its task run, not in a file of its own.
- Opening a large database after a clean shutdown does not read the whole file.
- Totals of task runs by state are kept with the writes that change them, so server start reads a few rows instead of the task-run history.
- Retention reads the oldest rows of a table, not the table, and a backup is made on a connection of its own, so neither holds up the writer for long.

Related: [Architecture](architecture.md).
