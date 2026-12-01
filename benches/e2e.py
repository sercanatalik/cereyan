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
    # nine modules has run, the median memory of one idle engine, and the time
    # a module with no engine waits for its first run to start. Baseline only:
    # no target until a change sets out to move them.
    "footprint_engines_9_modules": None,
    "engine_rss_mb": None,
    "engine_cold_start_ms": None,
    # The same nine modules with engine_scope = "project": one engine serves them.
    "footprint_engines_9_modules_project": None,
    "engine_cold_start_ms_project": None,
}
UNITS = {"footprint_engines_9_modules": "", "footprint_engines_9_modules_project": "", "engine_rss_mb": " MB"}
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
    srv = Server(home, proj, args=["--max-engines", "4"])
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


def bench_footprint(scope: str = "module") -> dict:
    """Nine modules on four processors, each run once in turn: the engines the
    server then keeps, their memory, and the cold start of each module's first run.
    In project scope the keys carry a ``_project`` suffix and memory is not read."""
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
            "footprint_engines_9_modules_project": float(len(engines)),
            "engine_cold_start_ms_project": sorted(cold)[len(cold) // 2],
        }
    results = {
        "footprint_engines_9_modules": float(len(engines)),
        "engine_cold_start_ms": sorted(cold)[len(cold) // 2],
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
    results.update(bench_footprint("project"))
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
            status = "misses target" if args.no_ceilings else "MISSES TARGET"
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
