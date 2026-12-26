"""Where a run's transitions and logs go: straight into the store (offline)
or through the reporter to a server (engine child)."""

from __future__ import annotations

import json
from urllib.parse import quote, urlencode

from .. import _core
from ..exceptions import CereyanError


class RunRejected(CereyanError):
    """The rules rejected a flow-level transition; the run adopts the server's state."""

    def __init__(self, reason: str, current: dict | None) -> None:
        self.reason = reason
        self.current = current
        super().__init__(f"transition rejected: {reason}")


class Backend:
    run_id: int
    offline: bool = False

    def transition_run(self, state_type: str, name: str | None = None, message: str | None = None,
                       details: dict | None = None) -> dict:
        raise NotImplementedError

    def create_task_run(self, name: str, task_key: str, dynamic_key: str, parents: list[str] | None = None,
                        pass_: int = 0, once: bool = False) -> tuple[str, int | None]:
        raise NotImplementedError

    def checkpoints(self) -> dict[str, dict]:
        """Checkpoints of the run's earlier attempts, by dynamic key; empty when there are none."""
        return {}

    def effects(self) -> list[dict]:
        """The effect journal of the run's earlier attempts: ``slot``, ``hash``, ``ref``, ``run_id``."""
        return []

    def lineage(self) -> str | None:
        """The external id of the run's lineage root, or None when unknown."""
        return None

    def in_doubt(self) -> list[str]:
        """Dynamic keys of ``once`` calls an earlier run of the lineage left unfinished."""
        return []

    def report_ahead(self) -> bool:
        """Send everything reported so far and wait until it is stored; False when it could not be."""
        self.flush()
        return True

    def task_state_get(self, scope: str, key: str) -> str | None:
        raise NotImplementedError

    def task_state_set(self, scope: str, key: str, value_json: str, effect: dict | None = None) -> None:
        raise NotImplementedError

    def task_state_delete(self, scope: str, key: str) -> bool:
        raise NotImplementedError

    def task_state_list(self) -> list[dict]:
        raise NotImplementedError

    def acquire_resources(self, resources: dict, logger):
        return None

    def release_resources(self, lease) -> None:
        pass

    # `effect` is a flow-body effect's journal entry (`RunContext.effect`),
    # written in the same store write as the effect itself.
    def emit_event(self, name: str, payload_json: str, task_run_external_id: str | None, resource: dict | None,
                   effect: dict | None = None, wait: bool = False) -> None:
        raise NotImplementedError

    def set_attributes(self, patch_json: str, effect: dict | None = None) -> None:
        """Merge a JSON object into the run's searchable attributes."""
        raise NotImplementedError

    def artifact(self, kind: str, data_json: str, key: str | None, task_run_external_id: str | None,
                 effect: dict | None = None) -> str:
        raise NotImplementedError

    def transition_task_run(self, external_id: str, state_type: str, name: str | None = None,
                            message: str | None = None, details: dict | None = None) -> dict:
        raise NotImplementedError

    def log(self, task_run_external_id: str | None, level: int, logger: str, timestamp: int, message: str) -> None:
        raise NotImplementedError

    def flush_logs(self) -> None:
        pass

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass

    def cancel_requested(self) -> bool:
        return False

    def get_input(self, index: int = 0):
        """The answer given to question `index` of this run, or None.

        The answer comes back as ``{"topic": ..., "prompt": ..., "input": ...}``.
        """
        return None

    def claim_message(self, topic: str, index: int = 0):
        """Atomically check answers and pending messages for `topic` at `index`.

        Returns the answer dict (``{"topic": ..., "input": ...}``) or None.
        """
        return None

    def send_message(self, topic: str, payload):
        """Send a message to this run on `topic` from outside."""
        pass


def _details(details: dict | None) -> str | None:
    return json.dumps(details) if details else None


def _mark(effect: dict | None) -> str | None:
    return json.dumps(effect) if effect is not None else None


_local_semaphores: dict[str, "threading.BoundedSemaphore"] = {}
_local_lock = __import__("threading").Lock()


class StoreBackend(Backend):
    """Writes to the store under the advisory lock, with no server.

    Task-run creations, transitions and log lines are buffered and applied to the
    store as a report, the way the server applies an engine's: one write for
    many events instead of one each. Everything else (the run's own states, the
    events and artifacts a flow makes, task state) is written directly, after the
    buffer: ``_sync`` runs first in every such method, so writes keep their
    order and a read sees the run's own task runs.
    """

    offline = True

    def __init__(self, store: _core.Store, run_id: int) -> None:
        self.store = store
        self.run_id = run_id
        self._reporter = _core.LocalReporter(store, run_id)

    def _sync(self) -> None:
        """Write what is buffered, so the store holds everything reported so far."""
        if self._reporter.pending():
            self._reporter.flush()

    def acquire_resources(self, resources: dict, logger):
        # Offline there is one process: resources are local semaphores.
        import threading

        acquired = []
        for name, amount in sorted(resources.items()):
            with _local_lock:
                sem = _local_semaphores.get(name)
                if sem is None:
                    sem = _local_semaphores[name] = threading.BoundedSemaphore(1)
            for _ in range(max(1, int(amount))):
                sem.acquire()
                acquired.append(sem)
        return acquired

    def release_resources(self, lease) -> None:
        for sem in lease or []:
            sem.release()

    _RUN_EVENTS = {
        ("Scheduled", "Late"): "run.late", ("Running", "Retrying"): "run.retrying", ("Completed", "Skipped"): "run.skipped",
        "Scheduled": "run.scheduled", "Pending": "run.pending", "Running": "run.running", "Completed": "run.completed",
        "Failed": "run.failed", "Crashed": "run.crashed", "Cancelled": "run.cancelled",
    }

    def transition_run(self, state_type, name=None, message=None, details=None) -> dict:
        self._sync()
        try:
            state = json.loads(self.store.transition(self.run_id, state_type, name, message, _details(details)))
        except _core.TransitionRejected as exc:
            raise RunRejected(str(exc), None) from None
        event = self._RUN_EVENTS.get((state["type"], state["name"])) or (
            self._RUN_EVENTS.get(state["type"]) if state["name"] not in ("AwaitingRetry", "AwaitingResource") else None
        )
        if event:
            self.store.append_event(event, json.dumps({"state": state["name"], "message": state.get("message")}), self.run_id, None, None)
            from ..rules import evaluate_offline, settle_expectations_offline

            evaluate_offline(self.store, event)
            if _core.is_terminal(state["type"]):
                settle_expectations_offline(self.store, self.run_id)
        return state

    def lineage(self) -> str | None:
        self._sync()
        return self.store.lineage(self.run_id)

    def in_doubt(self) -> list[str]:
        self._sync()
        return json.loads(self.store.in_doubt(self.run_id))

    def report_ahead(self) -> bool:
        # A `once` task's start has to be in the store before its body runs.
        self.flush()
        return True

    def create_task_run(self, name, task_key, dynamic_key, parents=None, pass_=0, once=False):
        external_id = _core.new_id()
        self._reporter.task_run_created(external_id, name, task_key, dynamic_key, list(parents or []), pass_, once)
        return external_id, None

    def checkpoints(self) -> dict[str, dict]:
        self._sync()
        return {c["dynamic_key"]: c for c in json.loads(self.store.checkpoints(self.run_id))}

    def effects(self) -> list[dict]:
        self._sync()
        return json.loads(self.store.effects(self.run_id))

    def task_state_get(self, scope, key):
        self._sync()
        return self.store.task_state_get(self.run_id, scope, key)

    def task_state_set(self, scope, key, value_json, effect=None):
        self._sync()
        self.store.task_state_set(self.run_id, scope, key, value_json, _mark(effect))

    def task_state_delete(self, scope, key):
        self._sync()
        return self.store.task_state_delete(self.run_id, scope, key)

    def task_state_list(self):
        self._sync()
        return json.loads(self.store.task_state_list(self.run_id))

    def transition_task_run(self, external_id, state_type, name=None, message=None, details=None) -> dict:
        # Buffered; the store applies the transition rules, and records the
        # task run's event, when the buffer is written.
        return json.loads(self._reporter.task_run_transition(external_id, state_type, name, message, _details(details)))

    def log(self, task_run_external_id, level, logger, timestamp, message) -> None:
        self._reporter.log(task_run_external_id, level, logger, timestamp, message)

    def emit_event(self, name, payload_json, task_run_external_id, resource, effect=None, wait=False):
        # The store acknowledges the write itself, so there is nothing more to wait for.
        self._sync()
        self.store.append_event(name, payload_json, self.run_id, None, json.dumps(resource) if resource else None,
                                task_run_external_id, _mark(effect))
        from ..rules import evaluate_offline

        evaluate_offline(self.store, name)

    def set_attributes(self, patch_json, effect=None):
        self._sync()
        self.store.set_run_attributes(self.run_id, patch_json, _mark(effect))

    def artifact(self, kind, data_json, key, task_run_external_id, effect=None):
        self._sync()
        row_id = self.store.task_run_row_id(task_run_external_id) if task_run_external_id else None
        aid = self.store.upsert_artifact(self.run_id, kind, data_json, key, row_id, _mark(effect))
        return str(aid)

    def flush_logs(self) -> None:
        self._sync()

    def flush(self) -> None:
        self._sync()
        self.store.flush()

    def close(self) -> None:
        self.flush()


class ReporterBackend(Backend):
    """Batched reporting to a server through the Rust client."""

    def __init__(self, client: _core.Client, run_id: int, report_seq: int = 0,
                 checkpoints: list[dict] | None = None, effects: list[dict] | None = None,
                 lineage: str | None = None, in_doubt: list[str] | None = None) -> None:
        self.client = client
        self._lineage = lineage or None
        self._in_doubt = list(in_doubt or [])
        self.run_id = run_id
        self._artifact_ids: dict = {}
        self._checkpoints = {c["dynamic_key"]: c for c in (checkpoints or [])}
        self._effects = list(effects or [])
        # What starts from here on is the run's own; see `stop_leftovers`.
        self._began = _core.start_clock()
        self._swept = False
        client.begin_run(run_id, report_seq)

    def checkpoints(self) -> dict[str, dict]:
        return dict(self._checkpoints)

    def effects(self) -> list[dict]:
        return list(self._effects)

    def lineage(self) -> str | None:
        return self._lineage

    def in_doubt(self) -> list[str]:
        return list(self._in_doubt)

    def report_ahead(self) -> bool:
        # `confirm` blocks until the server acknowledged the buffer. It raises for
        # a report it could not deliver, and for one the server would not take
        # because the run was deleted or handed to another engine.
        try:
            self.client.confirm(self.run_id)
        except Exception:  # noqa: BLE001
            return False
        return True

    def task_state_get(self, scope, key):
        from urllib.parse import urlencode

        status, text = self.client.get(f"/api/runs/{self.run_id}/state?" + urlencode({"scope": scope, "key": key}))
        if status >= 300 or not text:
            raise CereyanError(f"task_state read was refused ({status}): {text}")
        data = json.loads(text)
        return json.dumps(data["value"]) if data.get("found") else None

    def task_state_set(self, scope, key, value_json, effect=None):
        body = {"scope": scope, "key": key, "value": json.loads(value_json)}
        if effect is not None:
            body["effect"] = effect
        status, text = self.client.post(f"/api/runs/{self.run_id}/state", json.dumps(body))
        if status >= 300:
            raise CereyanError(f"task_state write was refused ({status}): {text}")

    def task_state_delete(self, scope, key):
        status, text = self.client.post(f"/api/runs/{self.run_id}/state", json.dumps({"scope": scope, "key": key, "delete": True}))
        if status >= 300:
            raise CereyanError(f"task_state delete was refused ({status}): {text}")
        return True

    def task_state_list(self):
        status, text = self.client.get(f"/api/runs/{self.run_id}/state")
        if status >= 300 or not text:
            raise CereyanError(f"task_state list was refused ({status}): {text}")
        return json.loads(text)

    def stop_leftovers(self) -> None:
        """Stop what the run left running, once, if it is being cancelled. Its
        end is reported after this, since that frees its resources."""
        if self._swept or not self.cancel_requested():
            return
        self._swept = True
        from .leftovers import stop_started_since

        stop_started_since(self._began)

    def transition_run(self, state_type, name=None, message=None, details=None) -> dict:
        if state_type in ("Cancelled", "Completed", "Failed"):
            self.stop_leftovers()
        accepted, body = self.client.transition_run(self.run_id, state_type, name, message, _details(details))
        data = json.loads(body) if body else {}
        if not accepted:
            raise RunRejected(data.get("reason", "rejected"), data.get("current"))
        if state_type in ("Cancelled", "Completed", "Failed", "Paused"):
            # Over: a run that ended by itself keeps the programs it left, even
            # if the server answers a later report of it with a stop.
            self._swept = True
        return data.get("state", data)

    def create_task_run(self, name, task_key, dynamic_key, parents=None, pass_=0, once=False):
        external_id = _core.new_id()
        self.client.task_run_created(self.run_id, external_id, name, task_key, dynamic_key, list(parents or []), pass_,
                                     once)
        return external_id, None

    def acquire_resources(self, resources: dict, logger):
        body = json.dumps({"run_id": self.run_id, "resources": resources, "wait_ms": 30000})
        while True:
            status, text = self.client.post("/api/resources/acquire", body)
            data = json.loads(text) if text else {}
            if status < 300 and "lease" in data:
                return data["lease"]
            if status >= 300:
                raise CereyanError(f"resource acquire failed: {status} {text}")
            logger.info("waiting for resource %s", data.get("waiting"))

    def release_resources(self, lease) -> None:
        try:
            self.client.post("/api/resources/release", json.dumps({"run_id": self.run_id, "lease": lease}))
        except Exception:  # noqa: BLE001
            pass

    def transition_task_run(self, external_id, state_type, name=None, message=None, details=None) -> dict:
        return json.loads(
            self.client.task_run_transition(self.run_id, external_id, state_type, name, message, _details(details))
        )

    def log(self, task_run_external_id, level, logger, timestamp, message) -> None:
        self.client.log(self.run_id, task_run_external_id, level, logger, timestamp, message)

    def emit_event(self, name, payload_json, task_run_external_id, resource, effect=None, wait=False):
        try:
            self.client.emit_event(self.run_id, name, payload_json, task_run_external_id, _mark(effect), wait)
        except RuntimeError as exc:
            raise CereyanError(f"event {name!r} could not be confirmed as stored: {exc}") from None

    def set_attributes(self, patch_json, effect=None):
        # The body is the attributes themselves, so the journal entry rides in the query.
        query = "?" + urlencode(effect) if effect is not None else ""
        status, text = self.client.post(f"/api/runs/{self.run_id}/attributes{query}", patch_json)
        if status >= 300:
            raise CereyanError(f"set_attributes was refused ({status}): {text}")

    def artifact(self, kind, data_json, key, task_run_external_id, effect=None):
        ext = self._artifact_ids.get((key, task_run_external_id)) if key else None
        new_ext = self.client.artifact(self.run_id, kind, data_json, key, task_run_external_id, ext, _mark(effect))
        if key:
            self._artifact_ids[(key, task_run_external_id)] = new_ext
        return new_ext

    def flush(self) -> None:
        self.client.flush(self.run_id)

    def close(self) -> None:
        self.client.end_run(self.run_id)

    def cancel_requested(self) -> bool:
        return self.client.cancel_requested(self.run_id)

    def get_input(self, index: int = 0):
        status, text = self.client.get(f"/api/runs/{self.run_id}/input?index={index}")
        if status >= 300 or not text:
            return None
        answer = json.loads(text).get("answer")
        return answer if isinstance(answer, dict) else None

    def claim_message(self, topic: str, index: int = 0):
        status, text = self.client.get(
            f"/api/runs/{self.run_id}/receive?{urlencode({'topic': topic, 'index': index})}"
        )
        if status >= 300 or not text:
            return None
        data = json.loads(text)
        if data.get("claimed"):
            return data
        return None

    def send_message(self, topic: str, payload):
        import json as _json
        body = _json.dumps({"payload": payload})
        status, text = self.client.post(
            f"/api/runs/{self.run_id}/messages/{quote(topic, safe='')}", body
        )
        if status >= 300:
            raise CereyanError(f"send_message refused ({status}): {text}")
