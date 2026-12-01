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

A server keeps one engine process for each module it serves, so a project of many small modules spends memory on engines rather than on work. Three numbers track this. They have a baseline but no target yet: they exist so that a change meant to reduce the footprint can show what it moved.

| Number | What it measures |
|---|---|
| `footprint_engines_9_modules` | Engines the server keeps once each of nine modules has run once, on four processors |
| `engine_rss_mb` | Median memory of one idle engine: proportional memory on Linux, resident memory elsewhere |
| `engine_cold_start_ms` | Median time from creating a run to its start, for a module with no engine yet |

On an Apple silicon laptop the server keeps 9 engines of about 34 MB each, and a module's first run starts about 42 ms after it is created, against about 1 ms once its engine is warm.

## How they are checked

`just bench` runs two suites:

- **Criterion benchmarks** in the Rust crates: the store's hot path (a transition on either table, and applying an engine report at three batch widths), bulk run creation and log append, the transition rules, matching, the stream payload built for every transition, and a dispatch poll against a 10k-run queue with half of it blocked.
- **The end-to-end benchmark** `benches/e2e.py`, which starts a server on a temporary home, generates its own fixtures (a million-run history, wide and log-heavy flows, a long backfill, an interval schedule), and measures each operation through the public API.

The end-to-end benchmark fails when a target is missed or when a number regresses more than 20 percent against the checked-in baseline for the platform, `benches/baseline.<platform>.json`. CI runs it on every push with `--quick`. When a regression is intentional, refresh the baseline in the same change with `just bench-baseline`. That rewrites every key, so read the table it prints before committing the result: a number that moved for a reason you have not established is not one to bless.

The two suites do different jobs. Only the end-to-end benchmark gates: it is the one with a checked-in baseline. Criterion keeps its baselines in `target/criterion/`, which is not committed, so it compares a run against the previous run on the same machine — what you want while you are changing the store, and no help at all in CI. A store regression small enough to hide inside end-to-end noise will not fail a build.

## What makes the numbers

- SQLite in WAL mode with `synchronous=NORMAL`, one writer thread with group commit, and a read pool, so reads never wait for writes.
- Integer rowids for joins and keyset pagination for every list endpoint, so the runs list costs the same at a million rows as at ten.
- An in-memory index of active runs, counters, the schedule heap, resources, and the rule index, so dispatch, counts, and matching do not query the database.
- Engines buffer transitions and logs in their embedded Rust core and report in batches serialised there; reports are accepted up to 64 MB and appended in one write per report.
- Opening a large database after a clean shutdown does not read the whole file.

Related: [Architecture](architecture.md).
