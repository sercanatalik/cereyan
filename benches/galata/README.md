# Galata workloads

This POSIX benchmark launches the published Cereyan 3.6.0 and 4.1.0 wheels in separate Python environments. Each scenario starts a real server on loopback in a new temporary home. Local subprocesses replace Galata binaries and notification sinks. The runner accepts no server URL, existing lane home, arbitrary executable or credentials. It passes a fixed environment to the server and an empty one to stand-ins. Run on a machine that permits child process inspection.

## Run

From the Cereyan checkout, install the two wheels and the runner's sampling dependency. The commands require Python 3.13 and uv. Output directories must be new.

```sh
for version in 3.6.0 4.1.0; do
    uv venv --python 3.13 "target/galata/$version"
    uv pip install --python "target/galata/$version/bin/python" "cereyan==$version"
done
bench=target/galata/4.1.0/bin/python
uv pip install --python "$bench" psutil==7.2.2
"$bench" -m unittest discover -s benches/galata
"$bench" benches/galata/run.py smoke target/galata/smoke
"$bench" benches/galata/run.py soak-smoke target/galata/short
"$bench" benches/galata/run.py full target/galata/full
"$bench" benches/galata/run.py soak target/galata/soak
```

Run each workload separately on an otherwise idle host. Full mode takes roughly five hours for three pairs in AB, BA, AB order. The candidate soak takes 24 hours. Keep the host awake. A missed setup window aborts a trial. Ctrl-C stops the server and its tracked children and keeps partial observations. Use a new directory for a retry.

Exit 0 means the observed checks passed, 1 means a safety failure, and 2 means incomplete observations. Execution errors raise an exception with a traceback. Inspect the reports even on exit 1. A fault that reliably reproduces a defect is evidence against that workload's safety. The published releases can fail these checks.

## Fixtures

`profiles.json` captures the schedule declarations, server budgets, retry delays, resource declarations, command exit tables and source hashes from sibling checkouts `galata-watcher/lane` and `galata-datawatch/py`. The runner checks those sources when present. With siblings absent, it identifies the stored revisions as offline snapshots. After reviewing a change, regenerate with `python3.13 benches/galata/profiles.py`, inspect the diff and adjust the synthetic protocols and timeline together. Regeneration alone cannot reproduce a new binary behaviour.

- **Watcher** uses four processors and six warm slots. The persistent stream holds no processor. Each stress burst aligns the ten checks and a stream restart at one instant using interval schedules. Expect ten completions and one overlap skip. The first burst warms the pool. Smoke measures one more and full measures 100 at five-second intervals. This accelerates repetition of the half-hour boundary. The candidate soak runs 1,440 measured bursts at one-minute intervals. The short soak runs two at five-second intervals.
- **Notifications** run in a clean project after a warmed no-op sample. Thirty-one account events exercise the 30-per-minute rule. One health event shares the workers. Local sinks delay 150 ms for account delivery and 10 ms for health. Emit-to-dispatch includes transport and queueing. An undispatched ID is classified as suppressed when the expected 30 account actions and health action finish.
- **Confirmation** uses a separate loopback proxy. Correlate event sequence numbers through the server's acknowledged sequence with the emit timestamp. This includes reporting and local proxy overhead. Fault trials hold the reply before marker acknowledgement, discard an interrupted request after cursor save, or hold the reply after commit and cursor save. A scripted stream reopens the cursor in another engine on the same server. Compare local cursor IDs, stored events, replays and local sink receipts independently. No external notification is delivered.
- **Datawatch** uses four processors, five warm slots and one galata-record unit. Relative to :15, run covariance and eleven sequential signals at minutes 0 and 30, compaction at 5 and projection at 25. The 305-second projection deliberately crosses :45. In smoke one minute maps to 0.2 seconds and projection takes 1.4 seconds. Then refuse one rebuild, fail three attempts of another and queue a writer alongside independent judge and retention readers. Retry delays are 30, 120 and 600 seconds in full mode and one second each in smoke. During cancellation, the next writer checks for the previous process tree before the runner inspects and cleans up survivors.

## Interpret the evidence

Each pair produces `summary.md`. Each release has `manifest.json`, `results.json` and per-scenario traces, server logs and measurements. The soak updates `watcher/progress.json` every ten bursts. Inspect raw RSS samples across comparable phases. A short run cannot establish sustained growth. RSS sums live processes and may double-count shared pages. CPU time covers sampled live processes. Short-lived binaries can fall between samples.

API schedule and run times use server UTC microseconds. Local intervals use host monotonic nanoseconds. Clock offset changes over 50 ms invalidate comparison. Run spans approximate held slots. Retry samples report busy processors and the waiting writer's queue status. Raw observations retain failures and skips. Read per-flow start delay separately from child execution. No-op request-to-entry includes local HTTP submission, an upper bound on dispatch time.

Use nearest-rank p95 from 20 observations and p99 from 100. A dash means insufficient evidence. Advisory targets are account and risk p99 below 100 ms, warmed no-op p95 below 5 ms and confirmation p99 below 50 ms. Compare all three matched pairs before making a release decision. Smoke and short soak results only verify the harness. Safety failures remain visible regardless of timing improvements.
