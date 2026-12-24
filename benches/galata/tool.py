"""Synthetic process protocol, including the cursor and cancellable descendants."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

root = Path(__file__).parent
name, seconds = sys.argv[1:]


def log(kind):
    with (root / "trace").open("a") as out:
        out.write(
            json.dumps(
                {
                    "kind": kind,
                    "name": name,
                    "t": time.monotonic_ns(),
                    "pid": os.getpid(),
                }
            )
            + "\n"
        )


log("child")
if name == "compact" and (root / "handoff").exists():
    for pid in (root / "handoff").read_text().split():
        try:
            os.kill(int(pid), 0)
            log("survivor-" + pid)
        except ProcessLookupError:
            pass
if name == "cursor":
    if not (root / "saved").exists():
        print("alert-1\nmark", flush=True)
        if sys.stdin.readline() == "ack\n":
            (root / "pending").write_text("alert-1")
            (root / "pending").replace(root / "saved")
            log("saved")
            while not (root / "finish").exists():
                time.sleep(0.01)
elif name == "tree":
    subprocess.run(
        [sys.executable, "-S", __file__, "leaf", seconds], env={}, check=True
    )
else:
    time.sleep(float(seconds))
log("end")
if name == "attempt":
    path = root / "attempts"
    count = int(path.read_text()) if path.exists() else 0
    path.write_text(str(count + 1))
    sys.exit(1 if count < 3 else 0)
if name == "refuse":
    sys.exit(2)
if name == "watch":
    sys.exit(3)
