"""Refresh with python profiles.py from a checkout beside both Galata repos."""

import ast
import hashlib
import json
import subprocess
import tomllib
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
FILE = HERE / "profiles.json"
LANES = {"watcher": "galata-watcher/lane", "datawatch": "galata-datawatch/py"}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def capture(path):
    config = path / "cereyan.toml"
    files = sorted((path / "flows").glob("*.py"))
    result = {
        "settings": tomllib.loads(config.read_text()),
        "flows": {},
        "contracts": {},
        "sources": {p.name: digest(p) for p in [config, *files]},
    }
    for p in files:
        for node in ast.parse(p.read_text()).body:
            if isinstance(node, ast.Assign):
                name = ast.unparse(node.targets[0])
                if name in (
                    "TABLES",
                    "WATCH",
                    "MAINTENANCE",
                    "QUIET",
                    "RETRY_DELAYS",
                    "CALCULATORS",
                    "SCHEDULE",
                ):
                    result["contracts"][f"{p.stem}.{name}"] = ast.unparse(node.value)
            if isinstance(node, ast.FunctionDef):
                for dec in node.decorator_list:
                    if isinstance(dec, ast.Call) and ast.unparse(dec.func) == "flow":
                        result["flows"][p.stem] = {
                            k.arg: ast.unparse(k.value) for k in dec.keywords
                        }
    return result


def verify():
    profiles = json.loads(FILE.read_text())
    revisions = {}
    for lane, rel in LANES.items():
        path = ROOT / rel
        expected = profiles[lane]
        if path.exists():
            current = capture(path)
            if current != expected["manifest"]:
                raise ValueError(
                    f"{lane} fixture drift. Review profiles.json against {path}"
                )
            revisions[lane] = revision(path)
        else:
            revisions[lane] = "offline snapshot " + expected["revision"]
    return profiles, revisions


def revision(path):
    return subprocess.check_output(
        ["git", "-C", str(path), "rev-parse", "HEAD"], text=True
    ).strip()


if __name__ == "__main__":
    FILE.write_text(
        json.dumps(
            {
                k: {"revision": revision(ROOT / v), "manifest": capture(ROOT / v)}
                for k, v in LANES.items()
            },
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )
