"""Run a matched pair or a single sustained Watcher trial."""

import argparse
import json
import os
import platform
import signal
import subprocess
import sys
import time
from pathlib import Path

import psutil

from profiles import FILE, HERE, digest, verify
from recovery import confirmations, probe
from report import analyse, compare
from runner import BIN, VERSIONS, Trial
from workloads import burst, datawatch, notifications, watcher


def manifest(version, mode, order):
    _, sources = verify()
    python = BIN / version / "bin/python"
    code = """import importlib.metadata as m,sys,json,hashlib
from cereyan import _core
print(json.dumps([m.version('cereyan'),sys.version,hashlib.sha256(open(_core.__file__,'rb').read()).hexdigest()]))"""
    installed, interpreter, sha = json.loads(
        subprocess.check_output([python, "-I", "-c", code], env={})
    )
    if installed != version:
        raise ValueError("incorrect runtime")

    def limit(name):
        p = Path("/sys/fs/cgroup") / name
        return p.read_text().strip() if p.is_file() else "host"

    conditions = {
        "sources": sources,
        "profile": digest(FILE),
        "fixtures": {f.name: digest(f) for f in HERE.glob("*.py")},
        "platform": platform.platform(),
        "machine": platform.machine(),
        "python": interpreter,
        "cpu": os.cpu_count(),
        "quota": limit("cpu.max"),
        "memory_limit": limit("memory.max"),
        "ram": psutil.virtual_memory().total,
        "filesystem": next(
            (p.fstype for p in psutil.disk_partitions(all=True) if p.mountpoint == "/"),
            "unknown",
        ),
        "seed": 0,
    }
    return {
        "conditions": conditions,
        "version": version,
        "mode": mode,
        "order": order,
        "started": time.time(),
        "extension_sha256": sha,
    }


def run(root, mode, order):
    root.mkdir(parents=True)
    paths = []
    for version in order:
        path = root / version
        path.mkdir()
        paths.append(path)
        print(path, mode, flush=True)
        (path / "manifest.json").write_text(
            json.dumps(manifest(version, mode, order), indent=2)
        )
        if mode.startswith("soak"):
            with Trial(path / "watcher", version, "watcher", mode).serve() as t:
                burst(t, 1440 if mode == "soak" else 2, 60 if mode == "soak" else 5)
        else:
            for name, work in [
                ("watcher", watcher),
                ("notifications", notifications),
                ("datawatch", datawatch),
            ]:
                print(name, flush=True)
                with Trial(
                    path / name,
                    version,
                    "datawatch" if name == "datawatch" else "watcher",
                    mode,
                ).serve() as t:
                    work(t)
            confirmations(path, version, mode)
            for phase in ("before_ack", "after_save", "after_commit"):
                probe(path, version, phase)
        results = analyse(path)
        print(results["safety"], results["failures"], results["gaps"], flush=True)
    compare(root, paths)
    return [json.loads((p / "results.json").read_text())["safety"] for p in paths]


def interrupt(*_):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["smoke", "full", "soak", "soak-smoke"])
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupt)
    statuses = []
    if args.mode == "full":
        args.output.mkdir(parents=True)
        for i in range(3):
            statuses += run(
                args.output / f"pair-{i + 1}",
                args.mode,
                VERSIONS if i % 2 == 0 else VERSIONS[::-1],
            )
    else:
        statuses = run(
            args.output,
            args.mode,
            VERSIONS[1:] if args.mode.startswith("soak") else VERSIONS,
        )
    return 1 if "FAIL" in statuses else 2 if "INCONCLUSIVE" in statuses else 0


if __name__ == "__main__":
    sys.exit(main())
