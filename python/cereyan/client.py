"""Thin HTTP client for a running cereyan server, used by the CLI, by
custom route handlers, and by the offline handoff. Standard library only."""

from __future__ import annotations

import json
import os
import socket
import urllib.parse
from typing import Any

from . import _core
from .exceptions import CereyanError


class ServerUnavailable(CereyanError):
    """No live server was found for the home directory."""


class ApiError(CereyanError):
    """The server answered with an error status; ``status`` and the decoded ``body`` are kept."""
    def __init__(self, status: int, body: Any) -> None:
        self.status = status
        self.body = body
        message = body.get("error") if isinstance(body, dict) else str(body)
        super().__init__(f"server returned {status}: {message}")


def discovery_file(home: str | None = None) -> str:
    """Path of ``server.json`` in ``home`` (default: the resolved runtime home)."""
    return os.path.join(home or _core.Store.resolve_home(None), "server.json")


def read_discovery(home: str | None = None) -> dict | None:
    """The parsed ``server.json`` of ``home``, or ``None`` when no server has written one."""
    path = discovery_file(home)
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def resolve_client_token(token: str | None = None, info: dict | None = None) -> str | None:
    """The token a client sends: an explicit value, else ``CEREYAN_TOKEN``, else, when
    ``info`` is the ``server.json`` of this machine's home and names a ``token_file``,
    the token the server generated there. Only discovery passes ``info``: a client
    built for an address by hand never sends this machine's token elsewhere."""
    explicit = token or os.environ.get("CEREYAN_TOKEN") or None
    if explicit:
        return explicit
    path = (info or {}).get("token_file")
    if not path:
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            return fh.read().strip() or None
    except OSError:
        return None


# `http.client` and `urllib.request` (and the `email` parser behind them) are
# imported on the first request, not here: every engine imports this module at
# start and most runs never make a request (tests/test_engine_import_cost.py).


def _unix_connection_class() -> type:
    import http.client

    class _UnixConnection(http.client.HTTPConnection):
        """HTTP/1.1 over a Unix domain socket."""

        def __init__(self, path: str, timeout: float) -> None:
            super().__init__("localhost", timeout=timeout)
            self._path = path

        def connect(self) -> None:
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(self.timeout)
            sock.connect(self._path)
            self.sock = sock

    return _UnixConnection


def __getattr__(name: str):
    # `_UnixConnection` subclasses http.client.HTTPConnection, so it is built on
    # first use and then kept, as if it had been defined here.
    if name == "_UnixConnection":
        cls = globals()["_UnixConnection"] = _unix_connection_class()
        return cls
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _micros(when) -> int | None:
    """A datetime or ISO 8601 string as microseconds since the epoch; naive means UTC."""
    if when is None:
        return None
    from datetime import datetime, timezone

    if isinstance(when, str):
        text = when.strip()
        when = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return int(when.timestamp() * 1_000_000)


class Client:
    """HTTP client for a running server, on the standard library only.

    Args:
        base_url: The server URL, for example ``http://127.0.0.1:4200``.
        timeout: Seconds to wait for a response.
        token: API token; defaults to ``CEREYAN_TOKEN``.
        socket_path: Connect over this Unix socket instead of TCP.

    Most methods return the decoded JSON of the matching endpoint (see the HTTP API
    reference) and raise `ApiError` on an error status or
    `ServerUnavailable` when the server cannot be reached.
    """
    def __init__(self, base_url: str = "", timeout: float = 30.0, token: str | None = None,
                 socket_path: str | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.token = resolve_client_token(token)
        self.socket_path = socket_path

    def _request(self, method: str, path: str, body: Any = None, params: dict | None = None) -> Any:
        import urllib.error
        import urllib.request

        target = path
        if params:
            clean = {k: v for k, v in params.items() if v is not None and v != ""}
            if clean:
                target += "?" + urllib.parse.urlencode(clean, doseq=True)
        data = None
        headers = {"accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["content-type"] = "application/json"
        if self.token:
            headers["authorization"] = f"Bearer {self.token}"
        if self.socket_path:
            return self._request_unix(method, target, data, headers)
        req = urllib.request.Request(self.base_url + target, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
                if not raw:
                    return None
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else {}
            except ValueError:
                payload = {"error": raw.decode("utf-8", "replace")}
            raise ApiError(exc.code, payload) from None
        except urllib.error.URLError as exc:
            raise ServerUnavailable(f"cannot reach {self.base_url}: {exc.reason}") from None

    def _request_bytes(self, method: str, path: str, data: bytes | None = None, params: dict | None = None) -> bytes:
        """Send or fetch raw bytes (persisted results); raises `ApiError` on an error status."""
        import urllib.error
        import urllib.request

        target = path
        if params:
            target += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        headers = {"content-type": "application/octet-stream"}
        if self.token:
            headers["authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(self.base_url + target, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=max(self.timeout, 120.0)) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else {}
            except ValueError:
                payload = {"error": raw.decode("utf-8", "replace")}
            raise ApiError(exc.code, payload) from None
        except urllib.error.URLError as exc:
            raise ServerUnavailable(f"cannot reach {self.base_url}: {exc.reason}") from None

    def _request_unix(self, method: str, target: str, data: bytes | None, headers: dict) -> Any:
        conn = (globals().get("_UnixConnection") or __getattr__("_UnixConnection"))(self.socket_path, self.timeout)
        try:
            conn.request(method, target, body=data, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
        except OSError as exc:
            raise ServerUnavailable(f"cannot reach unix socket {self.socket_path}: {exc}") from None
        finally:
            conn.close()
        if resp.status >= 400:
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else {}
            except ValueError:
                payload = {"error": raw.decode("utf-8", "replace")}
            raise ApiError(resp.status, payload)
        return json.loads(raw.decode("utf-8")) if raw else None

    # -- endpoints --------------------------------------------------------

    def health(self) -> bool:
        """``True`` when ``GET /api/health`` answers ``ok``; never raises."""
        try:
            return bool(self._request("GET", "/api/health").get("ok"))
        except CereyanError:
            return False

    def reachable(self) -> bool:
        """``True`` when a cereyan server answers ``GET /api/health`` at all, even
        unhealthy (503 while it cannot start engines); never raises. Commands use
        this, so an operator can still reach a server that is in trouble."""
        try:
            body = self._request("GET", "/api/health")
            # Another service on a port a stale server.json names is not ours.
            return isinstance(body, dict) and "ok" in body
        except ApiError as exc:
            return exc.status == 503 and isinstance(exc.body, dict) and "ok" in exc.body
        except CereyanError:
            return False

    def server(self) -> dict:
        """``GET /api/server``: version, home, engines, auth state, and listeners."""
        return self._request("GET", "/api/server")

    def flows(self, project: str | None = None, group: str | None = None) -> list[dict]:
        """``GET /api/flows``, optionally filtered by ``project`` and by ``group``.

        ``group`` matches the resolved group: the one a flow declared, else its
        project, so a project name selects that project's undeclared flows.
        """
        return self._request("GET", "/api/flows", params={"project": project, "group": group})

    def flow(self, flow_id: int) -> dict:
        """``GET /api/flows/{id}``: one flow with its schedules and summary."""
        return self._request("GET", f"/api/flows/{flow_id}")

    def runs(self, **filters: Any) -> dict:
        """``GET /api/runs`` with the given filters (``flow``, ``project``, ``group``, ``state_type``, ``tags``, ``limit``, ``cursor``, ...); returns the page."""
        return self._request("GET", "/api/runs", params=filters)

    def get_run(self, run_id: int) -> dict:
        """``GET /api/runs/{id}``: one run with its state and parameters."""
        return self._request("GET", f"/api/runs/{run_id}")

    def compare_runs(self, run_id: int, other_run_id: int) -> dict:
        """``GET /api/runs/compare``: what changed from ``run_id`` (the baseline) to ``other_run_id``.

        Parameters and attributes with a ``changed`` flag, the duration delta, each
        task's state and duration on both sides, ``first_divergence``, ``new_errors``
        (error lines and the failure message present only on the second run),
        artifact differences, and a ``summary`` of counts.
        """
        return self._request("GET", "/api/runs/compare", params={"ids": f"{run_id},{other_run_id}"})

    def task_runs(self, run_id: int) -> list[dict]:
        """``GET /api/runs/{id}/tasks``: the run's task runs."""
        return self._request("GET", f"/api/runs/{run_id}/tasks")

    def logs(self, run_id: int, after: int = 0, level: str | None = None, search: str | None = None,
             limit: int = 1000) -> dict:
        """``GET /api/runs/{id}/logs`` after sequence ``after``, optionally filtered by ``level`` and ``search``."""
        return self._request(
            "GET", f"/api/runs/{run_id}/logs", params={"after": after, "level": level, "search": search, "limit": limit}
        )

    def retry(self, run_id: int, from_: str = "failure") -> dict:
        """``POST /api/runs/{id}/retry``: a new run linked to a finished one that replays its
        completed tasks from their checkpoints and executes from ``from_``: ``"failure"``
        (the default), ``"start"``, or a task's dynamic key such as ``"transform-0"``.
        Returns ``{run, retry_of, from, replays, invalidated}``."""
        return self._request("POST", f"/api/runs/{run_id}/retry", body={"from": from_})

    def resume(self, run_id: int, input: Any) -> dict:
        """``POST /api/runs/{id}/resume``: answer a Paused run with ``input`` and schedule its next attempt."""
        return self._request("POST", f"/api/runs/{run_id}/resume", body={"input": input})

    def send_message(self, run_id: int, topic: str, payload: Any) -> dict:
        """``POST /api/runs/{id}/messages/{topic}``: send a message to a run on ``topic``."""
        import json
        return self._request("POST", f"/api/runs/{run_id}/messages/{urllib.parse.quote(topic, safe='')}", body={"payload": json.loads(json.dumps(payload))})

    def run_state(self, run_id: int, scope: str | None = None, key: str | None = None) -> Any:
        """``GET /api/runs/{id}/state``: the values a run stored with ``publish_state`` and ``task_state``.

        Without ``key``, a list of ``{scope, key, value}``; ``scope`` is ``""`` for the flow body
        and a task's dynamic key otherwise. With ``key`` (and ``scope``, default the flow body),
        ``{found, value}`` for that one entry."""
        return self._request("GET", f"/api/runs/{run_id}/state", params={"scope": scope, "key": key})

    def run_chain(self, run_id: int) -> dict:
        """``GET /api/runs/{id}/chain``: the runs linked to this one through handoffs,
        dependencies, retries and crash reruns, as ``{root, runs}`` in creation order,
        each run with its ``rule``, ``round`` and a ``result`` preview."""
        return self._request("GET", f"/api/runs/{run_id}/chain")

    def cancel(self, run_id: int) -> dict:
        """``POST /api/runs/{id}/cancel``: cancel a queued run at once or ask a running one to stop."""
        return self._request("POST", f"/api/runs/{run_id}/cancel")

    def bulk_runs(self, filter: dict[str, Any], action: str, *, dry_run: bool = False) -> dict:
        """``POST /api/runs/bulk``: apply ``action`` (``cancel``, ``delete`` or ``rerun``) to every run
        ``filter`` matches (the ``GET /api/runs`` filters as a dict, capped at 10,000 matches).
        With ``dry_run`` nothing changes; the result counts ``matched`` and ``affected``."""
        return self._request("POST", "/api/runs/bulk", body={"filter": filter, "action": action, "dry_run": dry_run})

    def engines(self) -> dict:
        """``GET /api/engines``: every engine with its status, engine processes not reaped yet
        (``retiring``), and the pool counters."""
        return self._request("GET", "/api/engines")

    def delete_run(self, run_id: int) -> None:
        """``DELETE /api/runs/{id}``: remove a finished run and its task runs, logs, and artifacts."""
        self._request("DELETE", f"/api/runs/{run_id}")

    def counts(self, project: str | None = None) -> dict:
        """``GET /api/counts``: run counts by state for the dashboard, optionally per ``project``."""
        return self._request("GET", "/api/counts", params={"project": project})

    def backfill(self, flow_id: int, parameter: str, start: str | None = None, end: str | None = None, *,
                 interval: Any = "1d", concurrency: int = 1, extra_parameters: dict | None = None,
                 reverse: bool = False, values: list[str] | None = None, missing_only: bool = False,
                 force: bool = False) -> dict:
        """``POST /api/flows/{id}/backfill``: create one run per step of ``parameter`` from ``start`` to ``end``,
        or one per entry of ``values``.

        Args:
            flow_id: The flow's id.
            parameter: The date or datetime parameter to step.
            start: First value, ISO formatted; not needed with ``values``.
            end: Last value, inclusive.
            interval: Step as seconds or a duration such as ``"1d"`` or ``"12h"``.
            concurrency: How many of the backfill's runs may execute at once.
            extra_parameters: Fixed values for other parameters.
            reverse: Create the newest value first.
            values: Explicit parameter values instead of a range, in this order.
            missing_only: Leave out values whose latest run completed.
            force: A restatement: the runs ignore targets, caches, checkpoints and ``bulk_complete``.

        Returns:
            The backfill status with its id, tag, and counts.
        """
        return self._request(
            "POST",
            f"/api/flows/{flow_id}/backfill",
            body={"parameter": parameter, "start": start or "", "end": end or "", "interval": interval,
                  "concurrency": concurrency, "extra_parameters": extra_parameters or {}, "reverse": reverse,
                  "values": list(values or []), "missing_only": missing_only, "force": force},
        )

    def backfill_status(self, backfill_id: int) -> dict:
        """``GET /api/backfills/{id}``: counts of the backfill's runs by state."""
        return self._request("GET", f"/api/backfills/{backfill_id}")

    def cancel_backfill(self, backfill_id: int) -> dict:
        """``POST /api/backfills/{id}/cancel``: cancel the backfill's remaining runs."""
        return self._request("POST", f"/api/backfills/{backfill_id}/cancel")

    def scheduler(self) -> dict:
        """``GET /api/scheduler``: whether every schedule is paused, since when, why, until when, and how many runs are held."""
        return self._request("GET", "/api/scheduler")

    def pause_scheduler(self, reason: str | None = None, until: "datetime | str | None" = None,
                        suppress_rules: bool = False) -> dict:
        """``POST /api/scheduler/pause``: hold every schedule until `resume_scheduler` or ``until``.

        Running runs, manual runs and backfills continue. ``until`` is a datetime
        (naive means UTC) or an ISO 8601 string. With ``suppress_rules`` the rules
        that would fire meanwhile are recorded as suppressed instead of acting.
        """
        return self._request("POST", "/api/scheduler/pause", body={
            "reason": reason, "until": _micros(until), "suppress_rules": suppress_rules,
        })

    def resume_scheduler(self) -> dict:
        """``POST /api/scheduler/resume``: end the global pause; held runs start and schedules catch up."""
        return self._request("POST", "/api/scheduler/resume")

    def schedules(self, flow_id: int) -> list[dict]:
        """``GET /api/flows/{id}/schedules``: the flow's schedules with their next fire times."""
        return self._request("GET", f"/api/flows/{flow_id}/schedules")

    def upcoming(self, flow_id: int) -> list[dict]:
        """``GET /api/flows/{id}/upcoming``: the runs materialised ahead for the flow."""
        return self._request("GET", f"/api/flows/{flow_id}/upcoming")

    def settings(self) -> dict:
        """``GET /api/settings``: resource totals, retention, and defaults."""
        return self._request("GET", "/api/settings")

    def events(self, kind: str | None = None, after: int = 0, limit: int = 100, **filters: Any) -> list[dict]:
        """``GET /api/events`` newest first, filtered by name prefix ``kind`` and other filters; with ``after`` returns events following that sequence number in ascending order."""
        params = {"name": kind, "limit": limit, **filters}
        if after:
            params["cursor"] = after
            params["ascending"] = "true"
        return self._request("GET", "/api/events", params=params)["items"]

    def rules(self) -> list[dict]:
        """``GET /api/rules``: every rule with its match clause, actions, guards, and fire counts."""
        return self._request("GET", "/api/rules")

    def create_rule(self, body: dict) -> dict:
        """``POST /api/rules``: create a data rule from a rule body."""
        return self._request("POST", "/api/rules", body=body)

    def variables(self) -> list[dict]:
        """``GET /api/variables``: every variable with secrets masked."""
        return self._request("GET", "/api/variables")

    def artifacts(self, run_id: int) -> list[dict]:
        """``GET /api/runs/{id}/artifacts``: the run's artifacts."""
        return self._request("GET", f"/api/runs/{run_id}/artifacts")

    def submit(self, project: str, flow: str, parameters: dict | None = None, *, name: str | None = None,
               tags: list[str] | None = None, module: str | None = None, source_dir: str | None = None,
               description: str | None = None, parameter_schema: dict | None = None,
               options: dict | None = None, flow_tags: list[str] | None = None,
               flow_group: str | None = None, created_by: str = "client",
               scheduled_time: int | None = None, delay: float | None = None,
               idempotency_key: str | None = None, idempotency_ttl: float | None = None) -> dict:
        """``POST /api/runs``: create a run with explicit project and flow, registering the flow when needed.

        This is the low-level call used by the offline handoff and by `run`; pass
        ``module`` and ``source_dir`` so the server can import a flow it has not seen.
        ``scheduled_time`` (microseconds) or ``delay`` (seconds) creates the run for
        later: it waits as Scheduled and starts at that time. ``idempotency_key``
        makes a repeated call within ``idempotency_ttl`` seconds (default a day)
        answer with the run first created; the returned run then carries
        ``conflict: True``, as it does when the flow's own ``unique`` key is held.
        """
        body: dict[str, Any] = {
            "project": project,
            "flow": flow,
            "parameters": parameters or {},
            "name": name,
            "tags": tags or [],
            "created_by": created_by,
        }
        if scheduled_time is not None:
            body["scheduled_time"] = int(scheduled_time)
        if delay is not None:
            body["delay"] = float(delay)
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key
        if idempotency_ttl is not None:
            body["idempotency_ttl"] = float(idempotency_ttl)
        if module is not None:
            body["module"] = module
        if source_dir is not None:
            body["source_dir"] = source_dir
        if description is not None:
            body["description"] = description
        if parameter_schema is not None:
            body["parameter_schema"] = parameter_schema
        if options is not None:
            body["options"] = options
        if flow_tags:
            body["flow_tags"] = flow_tags
        if flow_group is not None:
            body["flow_group"] = flow_group
        answer = self._request("POST", "/api/runs", body=body)
        if isinstance(answer, dict) and answer.get("conflict") and isinstance(answer.get("run"), dict):
            return {**answer["run"], "conflict": True}
        return answer

    def run(self, flow: str, project: str | None = None, *, name: str | None = None,
            tags: list[str] | None = None, at: "datetime | str | None" = None, delay: float | None = None,
            idempotency_key: str | None = None, idempotency_ttl: float | None = None,
            **parameters: Any) -> dict:
        """Create a run of a registered flow by name. Returns the run.

        ``at`` (a datetime, naive meaning UTC, or an ISO 8601 string) or ``delay``
        (seconds) creates the run for later instead of now.
        """
        from .params import to_json_value

        if project is None:
            matches = [f for f in self.flows() if f["name"] == flow]
            if not matches:
                raise CereyanError(f"no flow named {flow!r} is registered on the server")
            if len(matches) > 1:
                projects = sorted(m["project"] for m in matches)
                raise CereyanError(f"flow {flow!r} exists in several projects {projects}; pass project=")
            project = matches[0]["project"]
        return self.submit(project, flow, to_json_value(parameters), name=name, tags=tags,
                           scheduled_time=_micros(at), delay=delay,
                           idempotency_key=idempotency_key, idempotency_ttl=idempotency_ttl)


class AuthRequired(CereyanError):
    """The server requires a token the client does not have (or a wrong one)."""


def default_client(home: str | None = None, token: str | None = None) -> Client:
    """A client for the server recorded in ``server.json``; raises when none is live.

    Raises ``AuthRequired`` when the server needs a token this client cannot
    present, so callers never fall back to opening the store by mistake.
    """
    info = read_discovery(home)
    if not info:
        raise ServerUnavailable("no cereyan server is running (no server.json in the home directory)")
    url = info.get("url") or f"http://{info['host']}:{info['port']}"
    socket_path = info.get("socket")
    resolved = resolve_client_token(token, info)
    # Prefer the socket when the server needs a token we do not have.
    use_socket = bool(socket_path) and not resolved and os.path.exists(socket_path)
    client = Client(url, token=resolved, socket_path=socket_path if use_socket else None)
    if not client.reachable():
        raise ServerUnavailable(f"the server recorded in server.json ({client.base_url}) is not responding")
    if info.get("auth") and not use_socket:
        try:
            client.server()
        except ApiError as exc:
            if exc.status == 401:
                raise AuthRequired(
                    "the running server requires an API token: set CEREYAN_TOKEN or pass --token"
                    if not client.token else "the server rejected the API token"
                ) from None
            raise
    return client


# Set inside an engine the server or a worker started: that process belongs to
# one server, reached through this client, and never uses a store of its own.
_served: Client | None = None


def set_served(client: Client | None) -> None:
    """Make every API in this process go through ``client`` (engine children only)."""
    global _served
    _served = client


def served() -> Client | None:
    """The server this process is an engine of, when it is one."""
    return _served


def find_server(home: str | None = None) -> Client | None:
    """A client for the live server of ``home``, or ``None`` when there is none; raises ``AuthRequired`` when a token is needed."""
    if _served is not None:
        return _served
    try:
        return default_client(home)
    except ServerUnavailable:
        return None


# Module-level convenience API for route handlers and scripts.


def run(flow: str, project: str | None = None, **parameters: Any) -> dict:
    """Create a run of a registered flow on the live server and return it.

    Args:
        flow: Flow name.
        project: Project name; required when the name exists in several projects.
        **parameters: Flow parameters.

    Raises:
        ServerUnavailable: When no server is running for the home.
        CereyanError: When the flow is unknown or ambiguous.
    """
    return default_client().run(flow, project, **parameters)


def get_run(run_id: int) -> dict:
    """``GET /api/runs/{id}`` on the live server."""
    return default_client().get_run(run_id)


def list_runs(**filters: Any) -> list[dict]:
    """The items of ``GET /api/runs`` on the live server with the given filters."""
    return default_client().runs(**filters)["items"]


def list_flows(project: str | None = None) -> list[dict]:
    """``GET /api/flows`` on the live server, optionally filtered by ``project``."""
    return default_client().flows(project)


def cancel(run_id: int) -> dict:
    """``POST /api/runs/{id}/cancel`` on the live server."""
    return default_client().cancel(run_id)
