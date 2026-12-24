"""Copied into a disposable project. All activity stays under that project's root."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

from cereyan import App, emit_event, task

root = Path(__file__).parent
config = json.loads((root / "config.json").read_text())
app = App("galata-benchmark")


def record(kind, **data):
    with (root / "trace").open("a") as out:
        out.write(
            json.dumps(dict(kind=kind, t=time.monotonic_ns(), pid=os.getpid(), **data))
            + "\n"
        )


def child(name, seconds):
    return subprocess.call(
        [sys.executable, "-S", str(root / "_tool.py"), name, str(seconds)], env={}
    )


@task(retries=0)
def check(name: str, seconds: float):
    code = child(name, seconds)
    if code not in (0, 3):
        raise RuntimeError(code)


@app.flow
def noop():
    record("noop")


def register(name):
    def execute():
        record("enter", name=name)
        for command in config["signals"] if name == "signals" else [name]:
            check(command, config["projection"] if command == "project" else 0.04)
        record("exit", name=name)

    execute.__name__ = name
    return app.flow(
        name=name,
        max_concurrent=1,
        on_overlap="skip",
        resources={"galata-record": 1} if name in config["writers"] else {},
    )(execute)


for key in config["flows"]:
    if key not in ("stream", "rebuild"):
        globals()[key] = register(key)


@app.flow(holds_processor=False, max_concurrent=1, on_overlap="skip")
def stream():
    record("stream")
    while not (root / "stop").exists():
        time.sleep(0.05)


@app.rule(on="account.*", once="never", max_per_minute=30)
def notify(event, run):
    deliver(event["payload"]["id"], 0.15)


@app.rule(on="health.test", once="never")
def health(event, run):
    deliver("health", 0.01)


def deliver(uid, seconds):
    record("dispatch", uid=uid)
    child("notify", seconds)
    record("accepted", uid=uid)


@app.flow
def flood():
    for i in range(31):
        record("emit", uid=i)
        emit_event("account.alert", {"id": i})
    record("emit", uid="health")
    emit_event("health.test", {})


class Broken(Exception):
    pass


@task(retries=3, retry_delay=config["delays"], retry_on=(Broken,))
def attempt(refuse: bool):
    name = "refuse" if refuse else "attempt"
    record(name)
    code = child(name, 0.03)
    if code == 1:
        raise Broken("transient")
    if code == 2:
        raise ValueError("refused")


@app.flow(resources={"galata-record": 1})
def rebuild(refuse: bool = False):
    attempt(refuse)


@app.flow(resources={"galata-record": 1})
def cancel_writer():
    child("tree", 90)


@app.flow(holds_processor=False)
def recovery():
    record("engine")
    with subprocess.Popen(
        [sys.executable, "-S", str(root / "_tool.py"), "cursor", "0"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        env={},
    ) as binary:
        for line in binary.stdout:
            if line.startswith("alert"):
                emit_event("probe.alert", {"id": line.strip()})
            elif line.startswith("mark"):
                record("marker", uid="alert-1")
                while not (root / "permit").exists():
                    time.sleep(0.005)
                binary.stdin.write("ack\n")
                binary.stdin.flush()


@app.rule(on="probe.alert", once="never")
def probe_notification(event, run):
    record("accepted", uid=event["payload"]["id"])


@app.flow(holds_processor=False)
def confirmation(count: int):
    for uid in range(count):
        record("sent", uid=uid)
        emit_event("bench.confirm", {"id": uid})
        time.sleep(0.125)
