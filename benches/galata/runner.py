"""Isolated loopback Cereyan trial."""

import ast
import contextlib
import http.client
import json
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import psutil

from profiles import HERE, verify

HOST = "127.0.0.1"
BIN = HERE.parents[1] / "target/galata"
VERSIONS = ("3.6.0", "4.1.0")


def wait(test, timeout=20, interval=0.03):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if value := test():
            return value
        time.sleep(interval)
    raise TimeoutError(test)


def sample(proc):
    processes = [proc, *proc.children(recursive=True)]
    rss = cpu = 0
    engines = []
    for p in processes:
        with contextlib.suppress(psutil.NoSuchProcess):
            rss += p.memory_info().rss
            t = p.cpu_times()
            cpu += t.user + t.system
            if "cereyan.engine" in p.cmdline():
                engines.append(p.pid)
    return {
        "t": time.monotonic_ns(),
        "utc": time.time_ns(),
        "rss": rss,
        "cpu_seconds": cpu,
        "engines": engines,
        "processes": len(processes),
    }


def fresh(path, host):
    if host != HOST or path.exists() or path.is_symlink():
        raise ValueError("only fresh local stores allowed")
    path.mkdir(mode=0o700)


class Trial:
    def __init__(self, out, version, lane, mode="smoke", proxy=None):
        if version not in VERSIONS:
            raise ValueError(version)
        profiles, _ = verify()
        manifest = profiles[lane]["manifest"]
        data = profiles["datawatch"]["manifest"]["contracts"]
        self.config = {
            "flows": list(manifest["flows"]),
            "writers": [n for n, f in manifest["flows"].items() if "resources" in f],
            "signals": ast.literal_eval(data["signals.CALCULATORS"]),
            "delays": ast.literal_eval(data["rebuild.RETRY_DELAYS"])
            if mode == "full"
            else [1, 1, 1],
            "projection": 305 if mode == "full" else 1.4,
        }
        self.mode = mode
        self.full = mode == "full"
        self.out, self.version, self.settings = out, version, manifest["settings"]
        self.proxy = proxy
        self.samples = []
        self.runs = []
        self.stop = threading.Event()

    def api(self, path, body=None):
        conn = http.client.HTTPConnection(HOST, self.port, timeout=10)
        try:
            conn.request(
                "GET" if body is None else "POST",
                "/api/" + path,
                None if body is None else json.dumps(body),
                {"Content-Type": "application/json"},
            )
            res = conn.getresponse()
            data = res.read()
            if res.status >= 300:
                raise RuntimeError(path, res.status, data[:500])
            return json.loads(data or b"null")
        finally:
            conn.close()

    def trace(self, kind=None):
        return [
            row
            for line in (self.root / "trace").read_text().splitlines(keepends=True)
            if line.endswith("\n")
            and (row := json.loads(line))
            and (not kind or row["kind"] == kind)
        ]

    def monitor(self):
        while not self.stop.wait(5 if self.mode == "soak" else 0.25):
            try:
                point = sample(self.process)
                if "rebuild" in self.config["flows"]:
                    queue = self.api("queue")
                    point["busy"] = queue["processors"]["busy"]
                    point["blocked"] = {
                        str(item["run_id"]): item["reason"] for item in queue["in_line"]
                    }
                self.samples.append(point)
            except (OSError, RuntimeError, http.client.HTTPException) as exc:
                self.samples.append({"error": str(exc), "t": time.monotonic_ns()})
            except psutil.NoSuchProcess:
                break

    @contextlib.contextmanager
    def serve(self):
        self.out.mkdir(parents=True)
        with tempfile.TemporaryDirectory(prefix="galata-") as tmp:
            base = Path(tmp)
            self.root = base / "project"
            self.root.mkdir()
            home = base / "home"
            fresh(home, HOST)
            (self.root / "trace").touch()
            (self.root / "config.json").write_text(json.dumps(self.config))
            for src, dst in [("lane.py", "pipeline.py"), ("tool.py", "_tool.py")]:
                shutil.copy(HERE / src, self.root / dst)
            (self.root / "cereyan.toml").write_text(
                "".join(
                    f"[{section}]\n"
                    + "".join(f"{k} = {json.dumps(v)}\n" for k, v in fields.items())
                    for section, fields in self.settings.items()
                )
            )
            env = {
                "HOME": tmp,
                "PATH": "/usr/bin:/bin",
                "CEREYAN_HOME": str(home),
                "PYTHONNOUSERSITE": "1",
            }
            with socket.socket() as s:
                s.bind((HOST, 0))
                self.port = s.getsockname()[1]
            if self.proxy:
                self.proxy.attach(self.port, base, env)
            python = BIN / self.version / "bin/python"
            log = self.out / "serve.log"
            with log.open("w") as f:
                self.proc = subprocess.Popen(
                    [
                        python,
                        "-m",
                        "cereyan",
                        "serve",
                        self.root,
                        "--host",
                        HOST,
                        "--port",
                        str(self.port),
                        "--no-open",
                    ],
                    env=env,
                    cwd=self.root,
                    start_new_session=True,
                    stdout=f,
                    stderr=f,
                )
            thread = threading.Thread(target=self.monitor, daemon=True)
            try:
                self.process = psutil.Process(self.proc.pid)

                def ready():
                    if self.proc.poll() is not None:
                        raise RuntimeError(log.read_text()[-1500:])
                    if (home / "server.json").exists():
                        return self.api("flows")

                self.ids = {f["name"]: f["id"] for f in wait(ready)}
                self.save("flows", self.ids)
                self.samples.append(sample(self.process))
                thread.start()
                yield self
            finally:
                self.stop.set()
                if thread.is_alive():
                    thread.join()
                (self.root / "stop").touch()
                (self.root / "finish").touch()
                if self.proxy:
                    self.proxy.release.set()
                children = []
                with contextlib.suppress(psutil.Error, PermissionError):
                    children = self.process.children(recursive=True)
                self.proc.terminate()
                try:
                    self.proc.wait(8)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait()
                _, alive = psutil.wait_procs(children, timeout=2)
                for p in alive:
                    with contextlib.suppress(psutil.NoSuchProcess):
                        p.kill()
                self.save(
                    "observations",
                    {
                        "config": self.config,
                        "trace": self.trace(),
                        "samples": self.samples,
                        "runs": self.runs,
                        "cleanup_survivors": [p.pid for p in alive],
                    },
                )

    def save(self, key, value):
        (self.out / (key + ".json")).write_text(json.dumps(value, indent=1))

    def launch(self, name, **params):
        return self.api(f"flows/{self.ids[name]}/runs", {"parameters": params})["id"]

    def done(self, uid, timeout=30):
        def finished():
            run = self.api(f"runs/{uid}")
            if run["state"]["type"] in (
                "Completed",
                "Failed",
                "Cancelled",
                "Crashed",
                "Skipped",
            ):
                return run

        run = wait(finished, timeout, 1 if self.full and timeout > 300 else 0.03)
        self.runs.append(
            {
                k: run.get(k)
                for k in (
                    "id",
                    "flow_id",
                    "state",
                    "scheduled_time",
                    "start_time",
                    "end_time",
                    "created_at",
                )
            }
        )
        return run

    def schedule(self, name, due, period=3600, deadline=None):
        path = f"flows/{self.ids[name]}"
        args = {
            "kind": "interval",
            "interval": period,
            "anchor": due - period * 1000000,
            "timezone": "UTC",
        }
        if deadline:
            args["start_deadline"] = deadline
        self.api(path + "/schedules", args)
        return self.upcoming(name, due)

    def upcoming(self, name, due):
        rows = self.api(f"flows/{self.ids[name]}/upcoming?limit=500")
        return next(r["id"] for r in rows if r["scheduled_time"] == due)
