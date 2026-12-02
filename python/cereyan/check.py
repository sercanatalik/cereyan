"""``cereyan check``: import a directory the way ``serve`` does and report what
would stop it from serving cleanly, without opening the store.

The report is one dict, the same object ``cereyan check --json`` prints, so the
MCP tool that arrives later can serialise it unchanged.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from . import _core, apps
from .config import resource_totals
from .exceptions import CereyanError

PREVIEW_FIRES = 3


def _finding(level: str, kind: str, message: str, *, module: str | None = None,
             flow: str | None = None, detail: str | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"level": level, "kind": kind, "message": message}
    if module is not None:
        out["module"] = module
    if flow is not None:
        out["flow"] = flow
    if detail is not None:
        out["detail"] = detail
    return out


def _last_line(traceback_text: str) -> str:
    lines = [line for line in traceback_text.strip().splitlines() if line.strip()]
    return lines[-1] if lines else "import failed"


def _iso(micros: int, zone: str | None) -> str:
    try:
        tz = ZoneInfo(zone) if zone else timezone.utc
    except Exception:
        tz = timezone.utc
    return datetime.fromtimestamp(micros / 1_000_000, tz).isoformat()


def _describe_schedule(spec: dict[str, Any]) -> str:
    kind = spec.get("kind")
    if kind == "cron":
        return f"cron {spec.get('cron')}"
    if kind == "interval":
        return f"every {spec.get('interval')} s"
    if kind == "rrule":
        return f"rrule {spec.get('rrule')}"
    if kind == "continuous":
        return f"continuous, {spec.get('delay')} s after each run"
    return str(kind)


def reference_micros(now: datetime | str | None) -> int:
    """``now`` as microseconds UTC: a datetime, an ISO 8601 string (naive means UTC), or the clock."""
    if now is None:
        return _core.now_micros()
    if isinstance(now, str):
        try:
            now = datetime.fromisoformat(now)
        except ValueError:
            raise CereyanError(f"invalid --now {now!r}: expected an ISO 8601 instant such as 2026-09-20T06:00:00Z") from None
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return int(now.timestamp() * 1_000_000)


def _resource_declared(name: str, totals: dict) -> bool:
    """Whether a resource name, possibly templated (`api:{{ tenant }}`), has a
    total: its own, or a pattern total such as `api:*` that matches it once
    every placeholder is read as a wildcard."""
    import re
    from fnmatch import fnmatchcase

    if name in totals:
        return True
    wild = re.sub(r"\{\{[^}]*\}\}|\{[^}]*\}", "*", name)
    return any("*" in key and (fnmatchcase(wild, key) or fnmatchcase(key, wild)) for key in totals)


# Runs in a fresh interpreter: where each module resolves from one source_dir.
# find_spec imports parent packages but not the module, so flow code does not run.
_RESOLVE = """
import importlib.util, json, sys
source_dir, modules = json.loads(sys.stdin.read())
sys.path.insert(0, source_dir)
out, sys.stdout = sys.stdout, sys.stderr
found = {}
for m in modules:
    try:
        spec = importlib.util.find_spec(m)
        found[m] = [spec.origin if spec else None, None]
    except BaseException as exc:
        found[m] = [None, f"{type(exc).__name__}: {exc}"]
out.write(json.dumps(found))
"""


def _resolve_sources(flows: list) -> dict[tuple[str, str], tuple[str | None, str | None]]:
    """``(source_dir, module) -> (file, error)`` as an engine would import it:
    a new interpreter with only ``source_dir`` added to ``sys.path``."""
    import subprocess
    import sys

    by_dir: dict[str, set[str]] = {}
    for f in flows:
        if os.path.isfile(f.source_file):
            by_dir.setdefault(f.source_dir, set()).add(f.module)
    resolved: dict[tuple[str, str], tuple[str | None, str | None]] = {}
    for source_dir, modules in by_dir.items():
        # -P: no script directory or cwd on sys.path, so only source_dir decides.
        proc = subprocess.run([sys.executable, "-P", "-c", _RESOLVE], input=json.dumps([source_dir, sorted(modules)]),
                              capture_output=True, text=True, timeout=120)
        try:
            found = json.loads(proc.stdout)
        except ValueError:
            found = {m: [None, _last_line(proc.stderr) if proc.stderr else "could not resolve"] for m in modules}
        for module, (origin, error) in found.items():
            resolved[(source_dir, module)] = (origin, error)
    return resolved


def _same_file(a: str, b: str) -> bool:
    return os.path.normcase(os.path.abspath(a)) == os.path.normcase(os.path.abspath(b))


def _cpu_count() -> int:
    """CPUs this process may use, as the server counts them."""
    try:
        return len(os.sched_getaffinity(0)) or 1
    except AttributeError:
        return os.cpu_count() or 1


def _positive_int(value, default):
    try:
        n = int(value)
    except (TypeError, ValueError):
        return default
    return n if n >= 1 else default


def check_directory(directory: str, now: datetime | str | None = None) -> dict[str, Any]:
    """Import ``directory`` as ``cereyan serve`` would and report on it.

    Raises `CereyanError` when the directory cannot be checked at all. Never opens
    the store or writes to the runtime home.
    """
    from . import engine
    from .config import load_project_config
    from .serve import (ENGINE_SCOPES, discover_modules, engine_module_count, host_features, import_modules,
                        unheld_flow_count)

    directory = os.path.abspath(directory)
    if not os.path.isdir(directory):
        raise CereyanError(f"{directory} is not a directory")
    at = reference_micros(now)
    findings: list[dict[str, Any]] = []

    known_apps = {id(a) for a in apps.all_apps()}
    modules = discover_modules(directory)
    engine.runner.suppress_top_level_runs(True, "cereyan check is importing modules")
    try:
        failures = import_modules(directory, modules)
    finally:
        engine.runner.suppress_top_level_runs(False)
    failed = {name for name, _ in failures}
    for name, tb in failures:
        findings.append(_finding("error", "import", _last_line(tb), module=name, detail=tb))

    # Agents are defined on the server, not in modules; what the check can see here
    # is whether this host could run them at all.
    agents_table = load_project_config(directory).get("agents")
    if agents_table and not host_features().get("pydantic_ai"):
        findings.append(_finding(
            "warning", "agents",
            "cereyan.toml has an [agents] table but this host lacks the pydantic-ai extra, so agents cannot run here: "
            'pip install "cereyan[pydantic-ai]"',
        ))

    registered = [a for a in apps.all_apps() if id(a) not in known_apps] or apps.all_apps()
    flows = [f for app in registered for f in app.flows.values()]
    routes = [r for app in registered for r in app.routes]
    rules = [r for app in registered for r in app.rules]
    totals = resource_totals(directory)
    sources = _resolve_sources(flows)

    # Every module needs a warm engine of its own; fewer warm engines than
    # modules means engines are stopped and started to make room for each other.
    server_table = load_project_config(directory).get("server") or {}
    scope = server_table.get("engine_scope", "project")
    if scope not in ENGINE_SCOPES:
        findings.append(_finding(
            "error", "engines",
            f"[server] engine_scope is {scope!r}; it must be 'module' (one engine per flow module) or 'project' "
            "(an engine serves every module of its directory)",
        ))
        scope = "project"
    engine_modules = engine_module_count(flows, scope)
    processors = _positive_int(server_table.get("max_engines"), 1)
    configured = _positive_int(server_table.get("warm_engines"), None)
    cpus = _cpu_count()
    if processors > cpus:
        findings.append(_finding(
            "warning", "engines",
            f"[server] max_engines is {processors}, above this machine's {cpus} CPUs: runs that compute will share CPUs. "
            "That suits runs that mostly wait; for a flow that always waits, @flow(holds_processor=False) frees its "
            "processor instead",
        ))
    # The server's default: one per engine scope, and never fewer than the
    # processors plus the flows that keep an engine without holding one.
    default_warm = max(min(engine_modules, 2 * cpus), processors + unheld_flow_count(flows))
    warm = max(configured if configured is not None else default_warm, processors, 1)
    if engine_modules > warm:
        where = ("[server] warm_engines in cereyan.toml" if configured is not None
                 else f"the default warm engines (one per module, at most twice this machine's {cpus} CPUs)")
        findings.append(_finding(
            "warning", "engines",
            f"{engine_modules} flow modules share {warm} warm engine(s): {where} is below the number of modules, "
            f"so engines will be stopped and started to make room for each other. Set [server] warm_engines to "
            f"at least {engine_modules}; --warm-engines overrides it at serve time",
        ))

    flow_reports: list[dict[str, Any]] = []
    for f in flows:
        label = f"{f.project}/{f.name}"
        own: list[dict[str, Any]] = []
        if (f.source_dir, f.module) in sources:
            origin, error = sources[(f.source_dir, f.module)]
            if origin is None or not _same_file(origin, f.source_file):
                found = f"resolves to {origin}" if origin else "is not found"
                own.append(_finding("error", "source",
                                    f"module {f.module} {found} from {f.source_dir}, not {f.source_file}",
                                    flow=label, detail=error))
        if f.after:
            names = f.after.get("flows") or [f.after["flow"]]
            unknown = [n for n in names if not any(o.project == f.project and o.name == n for o in flows)]
            if unknown:
                own.append(_finding("error", "upstream",
                                    "unknown upstream flow " + ", ".join(f"'{n}'" for n in unknown), flow=label))
        previews: list[dict[str, Any]] = []
        for spec in f.schedules:
            key = spec.get("key")
            entry: dict[str, Any] = {"key": key, "kind": spec.get("kind"), "next": []}
            try:
                fires = _core.schedule_fires(json.dumps(spec), at, PREVIEW_FIRES)
            except ValueError as exc:
                own.append(_finding("error", "schedule", f"schedule {key} ({_describe_schedule(spec)}): {exc}", flow=label))
            else:
                entry["next"] = [_iso(m, spec.get("timezone")) for m in fires]
                # A continuous schedule has no fire times: its runs follow each other.
                upcoming = ("runs when served, then again after each run ends" if spec.get("kind") == "continuous"
                            else "next " + (", ".join(entry["next"]) or "never"))
                own.append(_finding("info", "schedule",
                                    f"schedule {key} ({_describe_schedule(spec)}): {upcoming}", flow=label))
            previews.append(entry)
        for name in sorted(f.resources):
            if not _resource_declared(name, totals):
                own.append(_finding("warning", "resource",
                                    f"resource '{name}' is not in [resources] of cereyan.toml", flow=label))
        findings.extend(own)
        flow_reports.append({
            "project": f.project, "name": f.name, "schedules": previews, "findings": own,
            # Where runs may go, and the fingerprint a remote worker's checkout must match.
            "runs_on": getattr(f, "runs_on", "any"),
            "fingerprint": _core.module_fingerprint(f.source_dir, f.module),
        })

    specs = [
        {"id": i, "method": r.method, "path": r.path, "source": f"{r.handler.__module__}:{r.handler.__qualname__}"}
        for i, r in enumerate(routes)
    ]
    if specs:
        try:
            _core.check_routes(json.dumps(specs))
        except ValueError as exc:
            findings.append(_finding("error", "route", str(exc)))

    errors = sum(1 for x in findings if x["level"] == "error")
    warnings = sum(1 for x in findings if x["level"] == "warning")
    return {
        "ok": errors == 0,
        "errors": errors,
        "warnings": warnings,
        "directory": directory,
        "now": _iso(at, None),
        "modules": [m for m in modules if m not in failed],
        "flows": flow_reports,
        "routes": [{"method": s["method"], "path": s["path"], "source": s["source"]} for s in specs],
        "rules": len(rules),
        "findings": findings,
    }


def render(report: dict[str, Any]) -> str:
    """The human form: findings grouped by module and flow, then one summary line."""
    lines: list[str] = []
    for x in report["findings"]:
        if x["kind"] == "import":
            lines.append(f"{x['module']}: import error: {x['message']}")
    for flow in report["flows"]:
        for x in flow["findings"]:
            prefix = {"error": "error", "warning": "warning", "info": ""}[x["level"]]
            lines.append(f"{x['flow']}: {prefix + ': ' if prefix else ''}{x['message']}")
    for x in report["findings"]:
        if x["kind"] == "route":
            lines.append(f"routes: error: {x['message']}")
    schedules = sum(len(f["schedules"]) for f in report["flows"])
    lines.append(
        f"checked {len(report['modules'])} module(s), {len(report['flows'])} flow(s), {len(report['routes'])} route(s), "
        f"{report['rules']} rule(s), {schedules} schedule(s) at {report['now']}: "
        f"{report['errors']} error(s), {report['warnings']} warning(s)"
    )
    return "\n".join(lines)
