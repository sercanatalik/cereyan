"""Engine lifecycle under churn: every retired engine is reaped, exits carry a
reason, and a pool with more modules than processors keeps making progress.

From an outage where engines told to exit were never waited on (thousands of
zombie children) and a full pool spawned and discarded engines in a loop.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time

import pytest

from server_helpers import ServerProcess

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="zombies are a Unix matter")

FLOW = '''
import time
from cereyan import App

app = App("{project}")

@app.flow
def {name}(seconds: float = 0.0):
    time.sleep(seconds)
'''

IMMORTAL = '''
import signal
import time
from cereyan import App

app = App("hang")

@app.flow(timeout_seconds=1)
def immortal(seconds: float = 60.0):
    # Ignores SIGTERM, so the timeout has to kill it.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    end = time.time() + seconds
    while time.time() < end:
        try:
            time.sleep(0.1)
        except KeyboardInterrupt:
            pass
'''


def zombie_children(ppid: int) -> list[int]:
    """PIDs of zombie children of `ppid`: /proc on Linux, ps elsewhere."""
    out: list[int] = []
    if os.path.isdir("/proc/self"):
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            try:
                with open(f"/proc/{entry}/stat") as fh:
                    stat = fh.read()
            except OSError:
                continue
            fields = stat.rsplit(")", 1)[1].split()
            if fields[0] == "Z" and int(fields[1]) == ppid:
                out.append(int(entry))
        return out
    ps = subprocess.run(["ps", "-A", "-o", "pid=,ppid=,stat="], capture_output=True, text=True, check=True)
    for line in ps.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 3 and int(parts[1]) == ppid and parts[2].startswith("Z"):
            out.append(int(parts[0]))
    return out


def assert_no_zombies(srv: ServerProcess, settle: float = 2.0) -> None:
    """No unreaped child beyond what two supervision ticks (1 s) allow."""
    deadline = time.time() + settle
    while True:
        z = zombie_children(srv.proc.pid)
        if not z or time.time() > deadline:
            break
        time.sleep(0.2)
    assert z == [], f"unreaped engine children: {z}"


def write_modules(d, names: list[str]) -> None:
    for i, name in enumerate(names):
        (d / f"{name}.py").write_text(FLOW.format(project=f"p{i}", name=name))


def start(isolated_home, d, **kwargs) -> ServerProcess:
    from cereyan import engine

    engine.close_store()
    return ServerProcess(str(isolated_home), str(d), **kwargs)


def run(srv: ServerProcess, names: list[str], name: str, **params) -> int:
    return srv.client.run(name, project=f"p{names.index(name)}", **params)["id"]


def wait_all(srv: ServerProcess, ids: list[int], timeout: float) -> list[dict]:
    deadline = time.time() + timeout
    return [srv.wait_run(i, timeout=max(1.0, deadline - time.time())) for i in ids]


def engine_number(engine_id: str | None) -> int:
    """`engine-<server pid>-<n>`: n counts every engine the server asked for."""
    try:
        return int((engine_id or "").rsplit("-", 1)[1])
    except (IndexError, ValueError):
        return -1


def test_engines_retired_after_each_run_are_reaped(isolated_home, tmp_path):
    d = tmp_path / "lane"
    d.mkdir()
    names = ["once"]
    write_modules(d, names)
    (d / "cereyan.toml").write_text("[server]\nengine_max_runs = 1\n")
    srv = start(isolated_home, d)
    try:
        ids = [run(srv, names, "once") for _ in range(200)]
        runs = wait_all(srv, ids, timeout=240)
        assert all(r["state"]["type"] == "Completed" for r in runs)
        assert_no_zombies(srv)
    finally:
        srv.stop()


def test_engines_evicted_between_two_modules_are_reaped(isolated_home, tmp_path):
    d = tmp_path / "lane"
    d.mkdir()
    names = ["left", "right"]
    write_modules(d, names)
    srv = start(isolated_home, d, max_engines=1)
    try:
        ids = [run(srv, names, names[i % 2]) for i in range(20)]
        runs = wait_all(srv, ids, timeout=120)
        assert all(r["state"]["type"] == "Completed" for r in runs)
        assert_no_zombies(srv)
    finally:
        srv.stop()


def test_engines_of_a_changed_module_are_reaped(isolated_home, tmp_path):
    d = tmp_path / "lane"
    d.mkdir()
    names = ["edited"]
    write_modules(d, names)
    srv = start(isolated_home, d)
    try:
        path = d / "edited.py"
        for i in range(5):
            srv.wait_run(run(srv, names, "edited"), timeout=30)
            later = time.time() + 10 * (i + 1)
            os.utime(path, (later, later))
            time.sleep(1.2)  # past the server's mtime cache
        srv.wait_run(run(srv, names, "edited"), timeout=30)
        assert_no_zombies(srv)
    finally:
        srv.stop()


def test_an_engine_killed_after_a_timeout_is_reaped(isolated_home, tmp_path):
    d = tmp_path / "lane"
    d.mkdir()
    (d / "hang.py").write_text(IMMORTAL)
    srv = start(isolated_home, d)
    try:
        rid = srv.client.run("immortal", project="hang")["id"]
        r = srv.wait_run(rid, timeout=30, until=lambda r: r["state"]["name"] == "TimedOut")
        pid = r.get("engine_pid")
        # The timeout terminates, waits 3 s, kills, then forgets the engine, which the next
        # sweep reaps. Wait for that rather than a fixed time: CI runners can be slow.
        if pid:
            from server_helpers import is_alive

            deadline = time.time() + 30
            while is_alive(pid) and time.time() < deadline:
                time.sleep(0.2)
            # A zombie still answers is_alive; ps tells the two apart.
            assert pid not in zombie_children(srv.proc.pid), "the killed engine was left a zombie"
            assert not is_alive(pid), "the engine was not killed within 30 s of its timeout"
        assert_no_zombies(srv)
    finally:
        srv.stop()


def test_an_engine_told_to_exit_hears_why(isolated_home, tmp_path):
    d = tmp_path / "lane"
    d.mkdir()
    names = ["quiet"]
    write_modules(d, names)
    (d / "cereyan.toml").write_text('[server]\nengine_max_runs = 1\nengine_scope = "module"\n')
    srv = start(isolated_home, d, max_engines=1)
    env = dict(os.environ, CEREYAN_LOG="debug", CEREYAN_SERVER=srv.info["url"])
    # Started by hand, so it holds the one processor and takes the run itself.
    engine = subprocess.Popen(
        [sys.executable, "-m", "cereyan.engine", "--engine-id", "manual-test", "--source-dir", str(d), "--module", "quiet"],
        env=env, stderr=subprocess.PIPE, text=True,
    )
    try:
        time.sleep(2)  # registered and parked in a long poll
        r = srv.wait_run(run(srv, names, "quiet"), timeout=30)
        assert r["state"]["type"] == "Completed"
        assert r.get("engine_id") == "manual-test"
        _, err = engine.communicate(timeout=30)
        assert engine.returncode == 0, err
        assert "exiting: max_runs" in err, err
    finally:
        if engine.poll() is None:
            engine.kill()
        srv.stop()


def test_more_modules_than_processors_still_make_progress(isolated_home, tmp_path):
    """9 modules, 4 processors, one module holding its processor throughout."""
    d = tmp_path / "lane"
    d.mkdir()
    names = [f"m{i}" for i in range(9)]
    write_modules(d, names)
    srv = start(isolated_home, d, max_engines=4, env={"CEREYAN_LOG": "debug"})
    try:
        stream = run(srv, names, "m0", seconds=600.0)
        srv.wait_run(stream, timeout=30, until=lambda r: r["state"]["type"] == "Running")
        started = time.time()
        # Interleaved, as minute schedules leave them after a backlog.
        ids = [run(srv, names, names[1 + i % 8]) for i in range(64)]
        runs = wait_all(srv, ids, timeout=180)
        elapsed = time.time() - started
        assert all(r["state"]["type"] == "Completed" for r in runs)
        spawned = max(engine_number(r.get("engine_id")) for r in runs) + 1
        minutes = max(1.0, elapsed / 60)
        assert spawned <= len(runs) + 9 * minutes, f"{spawned} engines for {len(runs)} runs"
        assert_no_zombies(srv)
        log = srv.read_log()
        churn = [line for line in log.splitlines() if "engine churn:" in line]
        # At most one line per module per minute.
        assert len(churn) <= 8 * minutes + 8, churn
    finally:
        srv.client.cancel(stream)
        srv.stop()
