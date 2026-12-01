"""Project-level ``cereyan.toml`` loading."""

from __future__ import annotations

import os
import sys
import tomllib
from functools import lru_cache

from .exceptions import ConfigError

CONFIG_FILE = "cereyan.toml"

HOME_ONLY_MESSAGE = (
    "cereyan.toml cannot set the store location: a [store] table is not allowed. "
    "The home is set by --home or CEREYAN_HOME only."
)


@lru_cache(maxsize=64)
def load_project_config(directory: str) -> dict:
    """Load and validate ``<directory>/cereyan.toml``; an absent file is ``{}``."""
    path = os.path.join(directory, CONFIG_FILE)
    if not os.path.isfile(path):
        return {}
    with open(path, "rb") as fh:
        try:
            data = tomllib.load(fh)
        except tomllib.TOMLDecodeError as exc:
            raise ConfigError(f"{path}: {exc}") from exc
    if "store" in data:
        raise ConfigError(f"{path}: {HOME_ONLY_MESSAGE}")
    server = data.get("server", {})
    if not isinstance(server, dict):
        raise ConfigError(f"{path}: [server] must be a table")
    for warning in unknown_keys(data):
        print(f"warning: {path}: {warning}", file=sys.stderr)
    return data


KNOWN_KEYS = {
    "server": {"host", "port", "base_path", "max_engines", "warm_engines", "engine_scope", "engine_max_runs", "cancel_grace_secs", "open_browser", "token",
               "socket", "enable_auth", "auth_cookie", "auth_scope", "login_url", "allowed_hosts",
               "allow_unauthenticated", "mcp_read_only", "metrics_public", "public_url"},
    "defaults": {"catchup", "crash_retries", "retain_days", "retain_runs_days", "retain_failed_runs_days",
                 "keep_last_runs_per_flow", "backup_every", "backup_keep", "retain_checkpoints_days"},
    "email": {"host", "port", "tls", "username", "password", "from"},
    "ui": {"title"},
    "worker": {"host", "name", "processors", "labels", "shared_paths", "token_file", "status_host", "status_port"},
    "agents": {"mcp_commands", "mcp_urls", "cost_per_day"},
}


def unknown_keys(data: dict) -> list[str]:
    out = []
    for table, keys in data.items():
        if table == "resources":
            continue
        if table not in KNOWN_KEYS:
            out.append(f"unknown table [{table}]")
            continue
        if isinstance(keys, dict):
            for k in keys:
                if k not in KNOWN_KEYS[table]:
                    out.append(f"unknown key {k!r} in [{table}]")
    return out


def email_settings(directory: str) -> dict | None:
    table = load_project_config(directory).get("email")
    if not table:
        return None
    if "host" not in table or "from" not in table:
        raise ConfigError("[email] needs host and from")
    return dict(table)


def server_settings(directory: str) -> dict:
    """The ``[server]`` table (host, port, max_engines, engine_max_runs, open_browser)."""
    return dict(load_project_config(directory).get("server", {}))


def worker_settings(directory: str) -> dict:
    """The ``[worker]`` table: host, name, processors, labels, shared_paths, token_file, status_host, status_port."""
    return dict(load_project_config(directory).get("worker", {}))


def resource_totals(directory: str) -> dict[str, float]:
    table = load_project_config(directory).get("resources", {})
    out = {}
    for k, v in (table or {}).items():
        try:
            out[str(k)] = float(v)
        except (TypeError, ValueError):
            raise ConfigError(f"[resources] {k} must be a number") from None
    return out


def defaults(directory: str) -> dict:
    """The ``[defaults]`` table (crash_retries)."""
    return dict(load_project_config(directory).get("defaults", {}))


def agents_settings(directory: str) -> dict:
    """The ``[agents]`` table: what a UI-defined agent may start or reach, and the daily cost cap.

    Absent lists allow nothing from the UI; ``cost_per_day`` of 0 means no cap.
    """
    table = load_project_config(directory).get("agents", {}) or {}
    out = {"mcp_commands": [], "mcp_urls": [], "cost_per_day": 0.0}
    for key in ("mcp_commands", "mcp_urls"):
        value = table.get(key, [])
        if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
            raise ConfigError(f"[agents] {key} must be a list of strings")
        out[key] = list(value)
    cap = table.get("cost_per_day", 0.0)
    try:
        out["cost_per_day"] = float(cap)
    except (TypeError, ValueError):
        raise ConfigError("[agents] cost_per_day must be a number") from None
    if out["cost_per_day"] < 0:
        raise ConfigError("[agents] cost_per_day must be zero or more")
    return out


def ui_title(directory: str) -> str | None:
    """``[ui] title`` as written; the server trims it, validates it, and falls back to ``cereyan``."""
    title = load_project_config(directory).get("ui", {}).get("title")
    return None if title is None else str(title)
