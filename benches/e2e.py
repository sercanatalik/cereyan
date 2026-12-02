"""End-to-end performance benchmark against the targets in the
performance-targets spec. Generates its own fixtures. Usage:

    uv run python benches/e2e.py [--update-baseline] [--quick]

Prints a table against benches/baseline.<platform>.json and exits 1 when a target
regresses more than 20 percent from the baseline (or misses its ceiling).
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import uuid

import platform

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
# Baselines are per platform: numbers from one machine do not transfer.
PLATFORM = f"{sys.platform}-{platform.machine()}".lower()
BASELINE = os.path.join(HERE, f"baseline.{PLATFORM}.json")
sys.path.insert(0, os.path.join(ROOT, "tests"))

TARGETS_MS = {
    "server_start_1m_runs": 200.0,
    "task_transitions_per_s": None,   # higher is better; ceiling below is a floor
    "log_lines_per_s": None,
    "runs_list_query_1m_ms": 10.0,
    "schedule_drift_ms": 50.0,
    "backfill_10k_create_ms": 1000.0,
    "warm_pool_overhead_ms": 5.0,
    "counts_ms": 5.0,
    # Microseconds, not milliseconds: this dict is ceilings for lower-is-better
    # numbers, and already mixes units via the _per_s keys above.
    "task_run_cost_us": 200.0,
    # A pool with more modules than processors: engines started per completed
    # run (about 1 when every run needs a fresh engine; the outage this guards
    # against reached 10) and the wall time for the batch.
    "churn_spawns_per_run": 1.5,
    "churn_64_runs_ms": 10_000.0,
    # Footprint of a project of many small modules: engines kept once each of
    # nine modules has run, and the time a module waits for its first run to
    # start. An engine serves the whole project by default, so one engine
    # stays and only the first run starts a process. Baseline only.
    "footprint_engines_9_modules": None,
    "engine_cold_start_ms": None,
    # The same nine modules with engine_scope = "module": an engine each. The
    # median memory of one idle engine is read here, where there are nine.
    "footprint_engines_9_modules_module": None,
    "engine_cold_start_ms_module": None,
    "engine_rss_mb": None,
    # What the targets above do not cover; each has a baseline and waits for a
    # change that sets out to move it (docs/design/performance.md).
    # A flow run as a plain script, per task, at two sizes: the cost grows with
    # the number of tasks in the run.
    "offline_task_cost_500_us": None,
    "offline_task_cost_5000_us": None,
    # task_run_cost_us without the per-task checkpoint, and with two rules defined.
    "task_run_cost_nockpt_us": None,
    "task_run_cost_rules_us": None,
    # A scheduled run on a module with no engine, and the worst of 50 schedules
    # due at one instant.
    "schedule_cold_drift_ms": None,
    "schedule_fanout_drift_ms": None,
    # Server start on a history with task runs, logs and events, held to the
    # server-start target.
    "server_start_history_ms": 200.0,
    # The server's memory once its stream has carried more than 65,536 events.
    "server_rss_mb": None,
    # Bytes on the wire, with compression offered, for what the UI reads.
    "ui_first_load_kb": None,
    "flows_payload_kb": None,
    "dashboard_poll_kb": None,
    "log_view_20k_kb": None,
    # What a page reads instead of those: a summary of the runs in a range in
    # place of the 500 newest, and the last 200 lines of a log in place of all.
    "run_summary_kb": None,
    "log_tail_kb": None,
}
UNITS = {
    "footprint_engines_9_modules": "", "footprint_engines_9_modules_module": "", "engine_rss_mb": " MB",
    "server_rss_mb": " MB", "ui_first_load_kb": " KB", "flows_payload_kb": " KB", "dashboard_poll_kb": " KB",
    "log_view_20k_kb": " KB", "run_summary_kb": " KB", "log_tail_kb": " KB",
}
# Ceilings that are reported and do not fail the run until a change meets them.
REPORT_ONLY: set[str] = set()
FLOORS = {"task_transitions_per_s": 20_000.0, "log_lines_per_s": 100_000.0}

PIPELINE = '''
import logging, os, time
from datetime import date
from cereyan import App, flow, task, Interval
app = App("bench")

@task
def noop(i: int = 0):
    return i

@app.flow
def warm():
    return os.getpid()

@app.flow
def many_tasks(n: int = 2000):
    for i in range(n):
        noop(i)

@app.flow(checkpoint=False)
def many_tasks_nockpt(n: int = 2000):
    for i in range(n):
        noop(i)

@app.flow
def many_logs(n: int = 100000):
    from cereyan import get_run_logger
    log = get_run_logger()
    for i in range(n):
        log.info("line %d", i)

@app.flow
def daily(day: date = date(2026, 1, 1)):
    return str(day)
'''


def api(url, path, body=None, method=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url + path, data=data, method=method or ("POST" if body is not None else "GET"), headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return json.loads(r.read() or b"null")
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"{method or 'POST' if body is not None else 'GET'} {path} -> {exc.code}: {exc.read().decode(errors='replace')}") from None


def wait_run(url, run_id, timeout=600):
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = api(url, f"/api/runs/{run_id}")
        if r["state"]["type"] in ("Completed", "Failed", "Crashed", "Cancelled"):
            return r
        time.sleep(0.02)
    raise RuntimeError("run did not finish")


def seed_runs(home, n):
    """Insert n historical runs directly (the store's schema is stable)."""
    env = dict(os.environ, CEREYAN_HOME=home)
    subprocess.run([sys.executable, "-c", "import cereyan, cereyan.engine as e; s=e.get_store(); s.upsert_flow('bench','daily','pipeline',%r); s.flush()" % os.path.join(home, "proj")], env=env, check=True)
    db = sqlite3.connect(os.path.join(home, "db.sqlite"))
    flow_id = db.execute("SELECT id FROM flow").fetchone()[0]
    now = int(time.time() * 1_000_000)
    rows = ((uuid.uuid4().bytes, flow_id, f"h{i}", "{}", "[]", "Completed", "Completed", now - i, now - i, now - i + 5, 5) for i in range(n))
    db.executemany(
        "INSERT INTO run (external_id, flow_id, name, parameters, tags, state_type, state_name, created_at, start_time, end_time, total_run_time) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        rows,
    )
    db.commit()
    db.close()


class Server:
    def __init__(self, home, directory, env=None, port=0, open_browser=False, args=None):
        self.home = home
        full = dict(os.environ, CEREYAN_HOME=home, **(env or {}))
        if not open_browser:
            full["CEREYAN_NO_BROWSER"] = "1"
        args = [sys.executable, "-m", "cereyan", "serve", directory, "--port", str(port)] + ([] if open_browser else ["--no-open"]) + list(args or [])
        self.t0 = time.perf_counter()
        self.proc = subprocess.Popen(args, env=full, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        path = os.path.join(home, "server.json")
        while not os.path.exists(path):
            if self.proc.poll() is not None:
                raise RuntimeError("server exited")
            time.sleep(0.002)
        self.started_ms = (time.perf_counter() - self.t0) * 1000
        self.url = json.load(open(path))["url"]
        while True:
            try:
                api(self.url, "/api/health")
                break
            except Exception:
                time.sleep(0.01)

    def stop(self):
        try:
            for e in api(self.url, "/api/server")["engines"]:
                os.kill(e["pid"], 9)
        except Exception:
            pass
        self.proc.terminate()
        self.proc.wait(timeout=60)


def bench(quick: bool) -> dict:
    results = {}
    home = tempfile.mkdtemp(prefix="cereyan-bench-")
    proj = os.path.join(home, "proj")
    os.makedirs(proj)
    with open(os.path.join(proj, "pipeline.py"), "w") as fh:
        fh.write(PIPELINE)
    # A module of its own that nothing runs until its schedule fires.
    with open(os.path.join(proj, "cold.py"), "w") as fh:
        fh.write(CHURN_MODULE.format(project="bench-cold", name="cold"))
    n_hist = 100_000 if quick else 1_000_000
    t0 = time.perf_counter()
    seed_runs(home, n_hist)
    print(f"seeded {n_hist} runs in {time.perf_counter() - t0:.1f}s", file=sys.stderr)
    srv = Server(home, proj)
    try:
        url = srv.url
        # Server start: measured by the Rust server (reconcile + bind) is inside the Python startup;
        # subtract interpreter startup by measuring a bare import.
        t0 = time.perf_counter()
        subprocess.run([sys.executable, "-c", "import cereyan"], check=True)
        interp_ms = (time.perf_counter() - t0) * 1000
        results["server_start_1m_runs"] = max(0.0, srv.started_ms - interp_ms)
        flows = {f["name"]: f for f in api(url, "/api/flows")}
        # Warm pool overhead: second run of a flow, Scheduled -> Running.
        first = api(url, f"/api/flows/{flows['warm']['id']}/runs", {"parameters": {}})
        wait_run(url, first["id"])
        overheads = []
        for _ in range(5):
            r = api(url, f"/api/flows/{flows['warm']['id']}/runs", {"parameters": {}})
            done = wait_run(url, r["id"])
            overheads.append((done["start_time"] - done["created_at"]) / 1000)
        results["warm_pool_overhead_ms"] = sorted(overheads)[len(overheads) // 2]
        # Task transitions: 2000 tasks = 6000 transitions plus creates.
        n_tasks = 2000
        r = api(url, f"/api/flows/{flows['many_tasks']['id']}/runs", {"parameters": {"n": n_tasks}})
        done = wait_run(url, r["id"])
        secs = (done["end_time"] - done["start_time"]) / 1e6
        results["task_transitions_per_s"] = (n_tasks * 3) / secs
        # The same run in the unit the workload is counted in: orchestration
        # cost for one short task run, Python task body included.
        results["task_run_cost_us"] = (done["end_time"] - done["start_time"]) / n_tasks
        r = api(url, f"/api/flows/{flows['many_tasks_nockpt']['id']}/runs", {"parameters": {"n": n_tasks}})
        done = wait_run(url, r["id"])
        results["task_run_cost_nockpt_us"] = (done["end_time"] - done["start_time"]) / n_tasks
        # Logs.
        n_logs = 100_000
        r = api(url, f"/api/flows/{flows['many_logs']['id']}/runs", {"parameters": {"n": n_logs}})
        done = wait_run(url, r["id"])
        # The engine flushes every report before finalizing, so all lines are stored.
        stored = api(url, f"/api/runs/{r['id']}/logs?limit=1&after={0}")
        assert stored["items"], "no logs stored"
        secs = (done["end_time"] - done["start_time"]) / 1e6
        results["log_lines_per_s"] = n_logs / secs
        # Runs list at N runs.
        api(url, f"/api/runs?flow=daily&limit=50")
        t0 = time.perf_counter()
        for _ in range(20):
            api(url, f"/api/runs?flow=daily&limit=50")
        results["runs_list_query_1m_ms"] = (time.perf_counter() - t0) * 1000 / 20
        # Counts.
        t0 = time.perf_counter()
        for _ in range(50):
            api(url, "/api/counts")
        results["counts_ms"] = (time.perf_counter() - t0) * 1000 / 50
        # Backfill of 10k runs.
        t0 = time.perf_counter()
        status = api(url, f"/api/flows/{flows['daily']['id']}/backfill", {"parameter": "day", "start": "1990-01-01", "end": "2017-05-18", "interval": "1d", "concurrency": 1})
        results["backfill_10k_create_ms"] = (time.perf_counter() - t0) * 1000
        assert status["total"] == 10_000, status["total"]
        api(url, f"/api/backfills/{status['id']}/cancel", {})
        # Schedule drift: an interval schedule anchored 3 s ahead.
        anchor = int(time.time() * 1_000_000) + 3_000_000
        sched = api(url, f"/api/flows/{flows['warm']['id']}/schedules", {"kind": "interval", "interval": 600, "anchor": anchor - 600 * 1_000_000, "timezone": "UTC"})
        upcoming = api(url, f"/api/flows/{flows['warm']['id']}/upcoming")
        target = min(u["scheduled_time"] for u in upcoming)
        run_id = next(u["id"] for u in upcoming if u["scheduled_time"] == target)
        done = wait_run(url, run_id)
        results["schedule_drift_ms"] = (done["start_time"] - target) / 1000
        api(url, f"/api/schedules/{sched['id']}", None, "DELETE")
        # The same for a module that has never run, so no engine has imported it.
        anchor = int(time.time() * 1_000_000) + 3_000_000
        sched = api(url, f"/api/flows/{flows['cold']['id']}/schedules", {"kind": "interval", "interval": 600, "anchor": anchor - 600 * 1_000_000, "timezone": "UTC"})
        upcoming = api(url, f"/api/flows/{flows['cold']['id']}/upcoming")
        target = min(u["scheduled_time"] for u in upcoming)
        run_id = next(u["id"] for u in upcoming if u["scheduled_time"] == target)
        done = wait_run(url, run_id)
        results["schedule_cold_drift_ms"] = (done["start_time"] - target) / 1000
        api(url, f"/api/schedules/{sched['id']}", None, "DELETE")
        # Server memory with the stream's ring full: one wide run carries about
        # three events per task.
        r = api(url, f"/api/flows/{flows['many_tasks_nockpt']['id']}/runs", {"parameters": {"n": 25_000}})
        done = wait_run(url, r["id"])
        assert done["state"]["type"] == "Completed", f"wide run ended {done['state']['type']}"
        seq = stream_latest(url)
        assert seq > 65_536, f"the stream carried only {seq} events"
        memory = engine_memory_mb(srv.proc.pid)
        if memory is not None:
            results["server_rss_mb"] = memory
    finally:
        srv.stop()
    return results


def stream_latest(url) -> int:
    """The sequence number of the last event the server's stream carried."""
    with urllib.request.urlopen(url + "/api/stream", timeout=30) as r:
        while True:
            line = r.readline().decode()
            if not line:
                raise RuntimeError("the stream closed before its hello")
            if line.startswith("data:") and "latest" in line:
                return int(json.loads(line[5:])["latest"])


OFFLINE = '''
import sys, time
from cereyan import flow, task

@task
def noop(i: int = 0):
    return i

@flow
def loop(n: int):
    for i in range(n):
        noop(i)

loop(1)  # opens the store and imports what a first run needs
n = int(sys.argv[1])
t0 = time.perf_counter()
loop(n)
print((time.perf_counter() - t0) * 1e6 / n)
'''


def bench_offline() -> dict:
    """A flow called from a plain script, with no server: microseconds per task
    at 500 and at 5,000 tasks in one run."""
    results = {}
    for n in (500, 5000):
        home = tempfile.mkdtemp(prefix="cereyan-offline-")
        script = os.path.join(home, "script.py")
        with open(script, "w") as fh:
            fh.write(OFFLINE)
        env = dict(os.environ, CEREYAN_HOME=os.path.join(home, "home"))
        out = subprocess.run([sys.executable, script, str(n)], env=env, capture_output=True, text=True, check=True).stdout
        results[f"offline_task_cost_{n}_us"] = float(out.strip().splitlines()[-1])
    return results


def bench_rules() -> dict:
    """many_tasks on a server with two rules defined: one on a failed run and
    one on every event, held back by a condition. Neither fires."""
    home = tempfile.mkdtemp(prefix="cereyan-rules-")
    proj = os.path.join(home, "proj")
    os.makedirs(proj)
    with open(os.path.join(proj, "pipeline.py"), "w") as fh:
        fh.write(PIPELINE)
    srv = Server(home, proj)
    try:
        url = srv.url
        # Port 9 is discard: nothing listens, and nothing is sent, since neither rule fires.
        action = [{"kind": "webhook", "url": "http://127.0.0.1:9/"}]
        api(url, "/api/rules", {"name": "on failure", "when": {"events": ["run.failed"]}, "do": action})
        api(url, "/api/rules", {"name": "everything", "when": {}, "condition": "false", "do": action})
        flows = {f["name"]: f for f in api(url, "/api/flows")}
        wait_run(url, api(url, f"/api/flows/{flows['warm']['id']}/runs", {"parameters": {}})["id"])
        n_tasks = 2000
        r = api(url, f"/api/flows/{flows['many_tasks']['id']}/runs", {"parameters": {"n": n_tasks}})
        done = wait_run(url, r["id"])
        assert done["state"]["type"] == "Completed", f"rules: run ended {done['state']['type']}"
        fired = sum(len(api(url, f"/api/rules/{rule['id']}/firings")) for rule in api(url, "/api/rules"))
        assert fired == 0, f"rules: {fired} firings, expected none"
    finally:
        srv.stop()
    return {"task_run_cost_rules_us": (done["end_time"] - done["start_time"]) / n_tasks}


def bench_fanout() -> dict:
    """Fifty schedules due at the same instant on four processors: the worst
    wait between that instant and a run's start."""
    home = tempfile.mkdtemp(prefix="cereyan-fanout-")
    proj = os.path.join(home, "proj")
    os.makedirs(proj)
    with open(os.path.join(proj, "pipeline.py"), "w") as fh:
        fh.write(PIPELINE)
    srv = Server(home, proj, args=["--max-engines", "4"])
    try:
        url = srv.url
        flow = {f["name"]: f for f in api(url, "/api/flows")}["warm"]
        wait_run(url, api(url, f"/api/flows/{flow['id']}/runs", {"parameters": {}})["id"])
        anchor = int(time.time() * 1_000_000) + 5_000_000
        for _ in range(50):
            api(url, f"/api/flows/{flow['id']}/schedules", {"kind": "interval", "interval": 600, "anchor": anchor - 600 * 1_000_000, "timezone": "UTC"})
        assert time.time() * 1_000_000 < anchor - 1_000_000, "fan-out: creating the schedules took too long"
        upcoming = api(url, f"/api/flows/{flow['id']}/upcoming?limit=500")
        target = min(u["scheduled_time"] for u in upcoming)
        ids = [u["id"] for u in upcoming if u["scheduled_time"] == target]
        assert len(ids) == 50, f"fan-out: {len(ids)} runs due at the instant, expected 50"
        runs = [wait_run(url, i) for i in ids]
        assert all(r["state"]["type"] == "Completed" for r in runs), "fan-out runs did not complete"
    finally:
        srv.stop()
    return {"schedule_fanout_drift_ms": max(r["start_time"] - target for r in runs) / 1000}


def seed_history(home, n):
    """Insert n completed runs with what a real history carries: 10 task runs
    each with 3 state rows, 20 log lines and 4 events."""
    seed_runs(home, n)
    db = sqlite3.connect(os.path.join(home, "db.sqlite"))
    db.execute("PRAGMA synchronous = OFF")
    flow_id = db.execute("SELECT id FROM flow").fetchone()[0]
    first = db.execute("SELECT MIN(id) FROM run").fetchone()[0]
    now = int(time.time() * 1_000_000)
    tasks = (
        (uuid.uuid4().bytes, first + i, "noop", "noop", f"noop-{t}", "Completed", "Completed", now, now, now, now + 5, 5)
        for i in range(n) for t in range(10)
    )
    db.executemany(
        "INSERT INTO task_run (external_id, run_id, name, task_key, dynamic_key, state_type, state_name, state_timestamp, created_at, start_time, end_time, total_run_time) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        tasks,
    )
    # The store keeps this total with its own writes; rows inserted here need it too.
    db.execute("INSERT INTO task_run_total (state_name, n) VALUES ('Completed', ?)", (n * 10,))
    first_task = db.execute("SELECT MIN(id) FROM task_run").fetchone()[0]
    states = (
        (first_task + i, kind, kind, now)
        for i in range(n * 10) for kind in ("Pending", "Running", "Completed")
    )
    db.executemany("INSERT INTO task_run_state (task_run_id, type, name, timestamp) VALUES (?,?,?,?)", states)
    logs = ((first + i, 20, "cereyan", now, f"line {line} of an ordinary length, as a flow would log it") for i in range(n) for line in range(20))
    db.executemany("INSERT INTO log (run_id, level, logger, timestamp, message) VALUES (?,?,?,?,?)", logs)
    events = (
        (uuid.uuid4().bytes, kind, now, first + i, flow_id, "run", str(first + i))
        for i in range(n) for kind in ("run.scheduled", "run.pending", "run.running", "run.completed")
    )
    db.executemany(
        "INSERT INTO event (external_id, kind, timestamp, run_id, flow_id, resource_kind, resource_id) VALUES (?,?,?,?,?,?,?)",
        events,
    )
    db.commit()
    counts = {t: db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("run", "task_run", "task_run_state", "log", "event")}
    db.close()
    assert counts == {"run": n, "task_run": n * 10, "task_run_state": n * 30, "log": n * 20, "event": n * 4}, counts


def wire_bytes(url, path) -> int:
    """Bytes of a response body as sent, with compression offered."""
    req = urllib.request.Request(url + path, headers={"accept-encoding": "br, gzip"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return len(r.read())


def bench_history(quick: bool) -> dict:
    """Server start on a history that has task runs, logs and events, and the
    size of what the UI reads from it."""
    import re

    results = {}
    home = tempfile.mkdtemp(prefix="cereyan-history-")
    proj = os.path.join(home, "proj")
    os.makedirs(proj)
    with open(os.path.join(proj, "pipeline.py"), "w") as fh:
        fh.write(PIPELINE)
    n = 10_000 if quick else 100_000
    t0 = time.perf_counter()
    seed_history(home, n)
    print(f"seeded a history of {n} runs in {time.perf_counter() - t0:.1f}s", file=sys.stderr)
    srv = Server(home, proj)
    try:
        url = srv.url
        t0 = time.perf_counter()
        subprocess.run([sys.executable, "-c", "import cereyan"], check=True)
        interp_ms = (time.perf_counter() - t0) * 1000
        results["server_start_history_ms"] = max(0.0, srv.started_ms - interp_ms)
        # First load: the page and every script and stylesheet it names.
        with urllib.request.urlopen(url + "/", timeout=30) as r:
            page = r.read().decode(errors="replace")
        assets = sorted(set(re.findall(r'(?:src|href)="([^"]+\.(?:js|css))"', page)))
        if assets:
            total = wire_bytes(url, "/") + sum(wire_bytes(url, urllib.parse.urlsplit(urllib.parse.urljoin(url + "/", a)).path) for a in assets)
            results["ui_first_load_kb"] = total / 1024
        results["flows_payload_kb"] = wire_bytes(url, "/api/flows") / 1024
        # The dashboard's poll: the 500 newest runs.
        assert len(api(url, "/api/runs?limit=500")["items"]) == 500
        results["dashboard_poll_kb"] = wire_bytes(url, "/api/runs?limit=500") / 1024
        # Reading 20,000 log lines of one run, a page of 1,000 at a time, as the log view does.
        flows = {f["name"]: f for f in api(url, "/api/flows")}
        r = api(url, f"/api/flows/{flows['many_logs']['id']}/runs", {"parameters": {"n": 20_000}})
        done = wait_run(url, r["id"])
        assert done["state"]["type"] == "Completed"
        total, after, lines = 0, 0, 0
        while True:
            path = f"/api/runs/{r['id']}/logs?limit=1000&after={after}"
            total += wire_bytes(url, path)
            page_ = api(url, path)
            lines += len(page_["items"])
            if not page_.get("next_cursor"):
                break
            after = page_["next_cursor"]
        assert lines >= 20_000, f"log view read {lines} lines"
        results["log_view_20k_kb"] = total / 1024
        tail = api(url, f"/api/runs/{r['id']}/logs?order=desc&limit=200")
        assert len(tail["items"]) == 200 and tail["total"] >= 20_000, tail.get("total")
        results["log_tail_kb"] = wire_bytes(url, f"/api/runs/{r['id']}/logs?order=desc&limit=200") / 1024
        # The dashboard's numbers for the last day, over every run in it.
        since = int(time.time() * 1_000_000) - 86_400_000_000
        summary = api(url, f"/api/runs/summary?start_after={since}")
        assert summary["total"] >= n, f"summary counted {summary['total']} of {n} runs"
        results["run_summary_kb"] = wire_bytes(url, f"/api/runs/summary?start_after={since}") / 1024
    finally:
        srv.stop()
    return results


CHURN_MODULE = '''
from cereyan import App
app = App("{project}")

@app.flow
def {name}(seconds: float = 0.0):
    import time
    time.sleep(seconds)
'''


def bench_churn() -> dict:
    """9 modules on 4 processors, one holding its processor: 64 short runs
    interleaved across the other 8, as a backlog of minute schedules leaves them."""
    home = tempfile.mkdtemp(prefix="cereyan-churn-")
    proj = os.path.join(home, "lane")
    os.makedirs(proj)
    names = [f"m{i}" for i in range(9)]
    for i, name in enumerate(names):
        with open(os.path.join(proj, f"{name}.py"), "w") as fh:
            fh.write(CHURN_MODULE.format(project=f"p{i}", name=name))
    # Module scope, where modules compete for engines: that is what this guards.
    srv = Server(home, proj, args=["--max-engines", "4", "--engine-scope", "module"])
    try:
        url = srv.url
        flows = {f["name"]: f for f in api(url, "/api/flows")}
        stream = api(url, f"/api/flows/{flows['m0']['id']}/runs", {"parameters": {"seconds": 600.0}})
        deadline = time.time() + 60
        while (state := api(url, f"/api/runs/{stream['id']}")["state"]["type"]) != "Running":
            if state in ("Completed", "Failed", "Cancelled", "Crashed") or time.time() > deadline:
                raise RuntimeError(f"churn: the long-running m0 run did not start ({state})")
            time.sleep(0.05)
        t0 = time.perf_counter()
        ids = [
            api(url, f"/api/flows/{flows[names[1 + i % 8]]['id']}/runs", {"parameters": {}})["id"]
            for i in range(64)
        ]
        runs = [wait_run(url, i) for i in ids]
        wall_ms = (time.perf_counter() - t0) * 1000
        assert all(r["state"]["type"] == "Completed" for r in runs), "churn runs did not complete"
        # Engine ids are engine-<server pid>-<n>; n counts every engine asked for.
        spawned = 1 + max(int(r["engine_id"].rsplit("-", 1)[1]) for r in runs)
        api(url, f"/api/runs/{stream['id']}/cancel", {})
    finally:
        srv.stop()
    return {"churn_spawns_per_run": spawned / len(ids), "churn_64_runs_ms": wall_ms}


def engine_memory_mb(pid: int) -> float | None:
    """Memory of one engine process in MB: proportional memory on Linux, which
    shares pages between the processes that map them, resident memory elsewhere.
    None when it cannot be read."""
    try:
        with open(f"/proc/{pid}/smaps_rollup") as fh:
            for line in fh:
                if line.startswith("Pss:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    try:
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True, check=True).stdout
        return int(out.strip()) / 1024
    except (OSError, subprocess.CalledProcessError, ValueError):
        return None


def bench_footprint(scope: str = "project") -> dict:
    """Nine modules on four processors, each run once in turn: the engines the
    server then keeps, their memory, and the cold start of each module's first run.
    In module scope the keys carry a ``_module`` suffix, and memory is read there."""
    home = tempfile.mkdtemp(prefix="cereyan-footprint-")
    proj = os.path.join(home, "lane")
    os.makedirs(proj)
    names = [f"m{i}" for i in range(9)]
    for i, name in enumerate(names):
        with open(os.path.join(proj, f"{name}.py"), "w") as fh:
            fh.write(CHURN_MODULE.format(project=f"p{i}", name=name))
    srv = Server(home, proj, args=["--max-engines", "4", "--engine-scope", scope])
    try:
        url = srv.url
        flows = {f["name"]: f for f in api(url, "/api/flows")}
        cold = []
        for name in names:
            r = api(url, f"/api/flows/{flows[name]['id']}/runs", {"parameters": {}})
            done = wait_run(url, r["id"])
            assert done["state"]["type"] == "Completed", f"footprint: {name} ended {done['state']['type']}"
            cold.append((done["start_time"] - done["created_at"]) / 1000)
        # Every run has completed; wait for each engine to be back asking for work.
        deadline = time.time() + 30
        while True:
            engines = [e for e in api(url, "/api/engines")["engines"] if e["host"] == "server" and e["status"] != "exiting"]
            if all(e["status"] == "idle" for e in engines) or time.time() > deadline:
                break
            time.sleep(0.05)
        memory = [m for m in (engine_memory_mb(e["pid"]) for e in engines if e.get("pid")) if m is not None]
    finally:
        srv.stop()
    if scope == "project":
        # Only the first run starts an engine; the rest import a module into it.
        return {
            "footprint_engines_9_modules": float(len(engines)),
            "engine_cold_start_ms": sorted(cold)[len(cold) // 2],
        }
    results = {
        "footprint_engines_9_modules_module": float(len(engines)),
        "engine_cold_start_ms_module": sorted(cold)[len(cold) // 2],
    }
    if memory:
        results["engine_rss_mb"] = sorted(memory)[len(memory) // 2]
    return results


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--update-baseline", action="store_true")
    ap.add_argument("--quick", action="store_true", help="seed 100k runs instead of 1M")
    ap.add_argument(
        "--no-ceilings",
        action="store_true",
        help="report absolute target misses without failing; regressions against a "
        "baseline for this platform still fail. For shared CI runners, whose speed the "
        "ceilings were never calibrated for",
    )
    args = ap.parse_args()
    results = bench(args.quick)
    results.update(bench_churn())
    results.update(bench_footprint())
    results.update(bench_footprint("module"))
    results.update(bench_offline())
    results.update(bench_rules())
    results.update(bench_fanout())
    results.update(bench_history(args.quick))
    baseline = json.load(open(BASELINE)) if os.path.exists(BASELINE) else {}
    if not baseline and not args.update_baseline:
        print(f"no baseline for {PLATFORM} ({BASELINE}); checking targets only", file=sys.stderr)
    failed = []
    print(f"{'target':28} {'result':>14} {'baseline':>14} {'ceiling':>10}  status")
    for name, value in results.items():
        base = baseline.get(name)
        higher_better = name in FLOORS
        ceiling = FLOORS.get(name) or TARGETS_MS.get(name)
        status = "ok"
        if ceiling is not None and ((higher_better and value < ceiling) or (not higher_better and value > ceiling)):
            status = "misses target" if args.no_ceilings or name in REPORT_ONLY else "MISSES TARGET"
        if base is not None:
            regressed = (value < base * 0.8) if higher_better else (value > base * 1.2)
            if regressed:
                status = "REGRESSED >20%"
        if status not in ("ok", "misses target"):
            failed.append(name)
        unit = "/s" if higher_better else UNITS.get(name, " µs" if name.endswith("_us") else " ms")
        print(f"{name:28} {value:14.2f}{unit:>0} {base if base is not None else float('nan'):14.2f} {ceiling if ceiling is not None else float('nan'):10.1f}  {status}")
    if args.update_baseline:
        json.dump(results, open(BASELINE, "w"), indent=2)
        print(f"baseline written to {BASELINE}")
        return 0
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
