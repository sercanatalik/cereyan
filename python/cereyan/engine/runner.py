"""Run execution: create or receive a run, drive it through its states, and
record task runs and logs through a backend. Used offline (store backend)
and by engine children (reporter backend)."""

from __future__ import annotations

import inspect
import json
import os
import signal
import sys
import threading
import time
import traceback
from dataclasses import dataclass
from typing import Any

from .. import _core, context, names
from .. import masking
from .. import logging as run_logging
from ..config import load_project_config
from .. import effects
from ..exceptions import Abort, CereyanError, RunPaused, Snooze, TaskInDoubt
from ..results import INLINE_MAX, _hash_inputs, cache_key, checkpoint_key, encode, inline_ref, result_store
from ..runners import Future, ThreadRunner, UpstreamFailed, collect_futures, resolve_futures
from ..schedules import retry_delay_for
from ..targets import resolve_output
from .backends import Backend, RunRejected, StoreBackend

_store: _core.Store | None = None
_home_override: str | None = None
_last_outcome: dict | None = None
# Set while a server discovers modules and inside engine children: a flow
# called at import time (outside any run) must not start a new run.
_suppress_top_level_runs: bool = False
_suppress_reason: str = ""


def suppress_top_level_runs(enabled: bool, reason: str = "") -> None:
    global _suppress_top_level_runs, _suppress_reason
    _suppress_top_level_runs = enabled
    _suppress_reason = reason


class RunFailed(CereyanError):
    """A run executed by a server did not complete."""

    def __init__(self, run: dict) -> None:
        self.run = run
        state = run.get("state", {})
        message = state.get("message") or state.get("name", "failed")
        super().__init__(f"run {run.get('name')} ended {state.get('name')}: {message}")


class TaskCancelled(BaseException):
    """Raised inside a task body when the run is being cancelled."""


@dataclass
class RunInfo:
    id: int
    external_id: str
    name: str
    #: Which execution of the run's body this is; the server counts it from the
    #: task runs already recorded, so a resumed run continues where it left off.
    pass_: int = 0
    #: A forced (restated) run ignores targets, cache hits and checkpoints.
    force: bool = False


def configure(home: str | None) -> None:
    """Set the home directory for this process (the ``--home`` flag)."""
    global _home_override
    _home_override = home


def resolved_home() -> str:
    return _core.Store.resolve_home(_home_override)


def get_store() -> _core.Store:
    global _store
    from .. import client as client_module

    if client_module.served() is not None:
        # An engine child: the store belongs to its server, which may be on
        # another machine. Opening the local home would quietly read and write
        # a different store (the worker's), so every API takes the server path.
        raise _core.StoreLocked("this process is an engine of a server; it uses the server's store")
    if _store is None:
        _store = _core.Store.open(_home_override)
    return _store


def close_store() -> None:
    """Release the store and its lock (used by tests and the CLI)."""
    global _store
    if _store is not None:
        try:
            _store.flush()
        finally:
            _store = None


def last_outcome() -> dict | None:
    """The run and task runs of the most recent flow call in this process."""
    return _last_outcome


def _set_outcome(run: dict | None, tasks: list[dict]) -> None:
    global _last_outcome
    _last_outcome = {"run": run, "tasks": tasks}


def _error_message(exc: BaseException) -> str:
    text = masking.mask(str(exc))
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__


def _failure_details(exc: BaseException) -> dict:
    details = {"traceback": masking.mask(traceback.format_exc()), "exception": type(exc).__name__}
    if isinstance(exc, Abort):
        # A refused retry, not an exhausted one: the UI and rules can tell them
        # apart without parsing the message.
        details["abort"] = str(exc) or True
    return details


def should_retry(
    exc: BaseException,
    attempt: int,
    *,
    retries: int,
    retry_on: tuple | None,
    retry_when: Any = None,
    timed_out: bool,
    logger,
) -> bool:
    """Whether a failed attempt is tried again.

    Both retry loops ask this rather than deciding inline, so a flow and a task
    answer the same question. Each loop keeps its own cancellation handling:
    the flow catches `KeyboardInterrupt` in an earlier arm, while a task run
    also has `TaskCancelled` to consider.
    """
    if attempt >= retries or timed_out:
        return False
    if isinstance(exc, Abort):
        return False
    if isinstance(exc, KeyboardInterrupt):
        return False
    if retry_on is not None and not isinstance(exc, retry_on):
        return False
    if retry_when is not None:
        try:
            return bool(retry_when(exc, attempt))
        except BaseException as predicate_error:  # noqa: BLE001 - the original failure is the one that matters
            logger.warning(
                "retry_when raised (%s); not retrying, and keeping the original failure",
                _error_message(predicate_error),
            )
            return False
    return True


def register_flow(store: _core.Store, flow) -> int:
    load_project_config(flow.source_dir)
    return store.upsert_flow(
        flow.project,
        flow.name,
        flow.module,
        flow.source_dir,
        flow.description,
        json.dumps(flow.tags),
        json.dumps(flow.schema),
        json.dumps(flow.options),
        flow.declared_group,
    )


def run_hooks(hooks, owner, run: dict | Any, state: dict, logger) -> None:
    """Call hooks with (flow_or_task, run, state); errors are logged only."""
    for hook in hooks or ():
        try:
            hook(owner, run, state)
        except Exception:  # noqa: BLE001
            logger.error("hook %s raised:\n%s", getattr(hook, "__name__", hook), traceback.format_exc())


def _record_result(ctx: context.RunContext, result: Any, logger) -> None:
    """Keep the body's return value as the flow-level state ``result`` when it is
    JSON and small, so rules and the next agent in a chain can read it. Anything
    else is left to the caller, as before."""
    if result is None:
        return
    from ..inputs import publish_state
    from ..task_state import get as state_get

    try:
        if state_get("result", None) is not None:
            return  # the flow keeps its own note under that key
        publish_state("result", result)
    except CereyanError as exc:
        logger.debug("result not recorded: %s", exc)
    except Exception as exc:  # noqa: BLE001
        logger.debug("result not recorded: %s: %s", type(exc).__name__, exc)


def _run_dict(ctx: context.RunContext) -> dict:
    return {
        "id": ctx.id,
        "external_id": ctx.external_id,
        "name": ctx.name,
        "flow": ctx.flow.name,
        "project": ctx.project,
        "parameters": ctx.parameters,
    }


class _FlowTimeout:
    """Flow timeout for the main thread (offline path).

    SIGALRM where the platform has it. Elsewhere (Windows) a timer thread
    raises SIGINT, whose C handler also wakes a main thread in time.sleep, and
    a SIGINT handler turns it into TimeoutError; a real Ctrl-C still reaches
    the previous handler. Only the main thread can be interrupted, so a flow
    called from another thread runs without a timeout, with a warning.
    """

    def __init__(self, seconds: float | None, logger=None) -> None:
        self.seconds = seconds
        self.previous = None
        on_main = threading.current_thread() is threading.main_thread()
        self.active = bool(seconds) and on_main
        self.alarm = self.active and hasattr(signal, "setitimer")
        if seconds and not on_main and logger is not None:
            logger.warning(
                "timeout_seconds=%s is not enforced: the flow was called off the main thread, the only one a timeout can interrupt",
                seconds,
            )
        self._lock = threading.Lock()
        self._timer: threading.Timer | None = None
        self._fired = False
        self._finished = False

    def __enter__(self):
        if self.alarm:
            def handler(signum, frame):
                raise TimeoutError(f"flow exceeded {self.seconds} s")

            self.previous = signal.signal(signal.SIGALRM, handler)
            signal.setitimer(signal.ITIMER_REAL, self.seconds)
        elif self.active:
            self.previous = signal.signal(signal.SIGINT, self._on_sigint)
            self._timer = threading.Timer(self.seconds, self._fire)
            self._timer.daemon = True
            self._timer.start()
        return self

    def _fire(self) -> None:
        with self._lock:
            if not self._finished:
                self._fired = True
                signal.raise_signal(signal.SIGINT)

    def _on_sigint(self, signum, frame):
        if self._fired:
            self._fired = False
            raise TimeoutError(f"flow exceeded {self.seconds} s")
        if callable(self.previous):
            return self.previous(signum, frame)
        if self.previous == signal.SIG_IGN:
            return None
        raise KeyboardInterrupt

    def __exit__(self, *exc):
        if self.alarm:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, self.previous)
        elif self.active:
            try:
                with self._lock:
                    self._finished = True
                self._timer.cancel()
            finally:
                try:
                    signal.signal(signal.SIGINT, self.previous)
                except BaseException:
                    # signal.signal runs a pending handler before swapping, so a
                    # timer that fired as the body returned raises here, with
                    # this handler still installed: swap again, then raise.
                    signal.signal(signal.SIGINT, self.previous)
                    raise
        return False


def _wait_for_futures(ctx: context.RunContext, logger) -> None:
    pending = [f for f in list(ctx.futures) if not f.done()]
    if pending:
        logger.info("waiting for %d unfinished task(s)", len(pending))
        for f in pending:
            try:
                f.wait()
            except Exception:  # noqa: BLE001
                pass


def execute_run(flow, values: dict[str, Any], backend: Backend, run: RunInfo) -> Any:
    """Drive one run: Pending, Running, the body (with retries), then a terminal state.

    Raises the flow's exception after recording Failed. Returns None without
    raising when the server rejected a transition (the run adopts the
    server's state) or when the run was cancelled cooperatively.
    """
    runner = flow.runner or ThreadRunner()
    runner.start()
    ctx = context.RunContext(
        id=run.id,
        external_id=run.external_id,
        name=run.name,
        flow=flow,
        parameters=values,
        backend=backend,
        runner=runner,
        pass_=run.pass_,
        force=run.force,
    )
    if flow.checkpoint is not False and not ctx.force:
        try:
            ctx.checkpoints = dict(backend.checkpoints())
        except Exception:  # noqa: BLE001 - a missing map only costs a replay
            ctx.checkpoints = {}
        ctx.replaying = bool(ctx.checkpoints)
        try:
            # Artifacts are each run's own records: a crash rerun shows its own,
            # so only this run's artifact slots are skipped.
            ctx.effects = {
                e["slot"]: {"hash": e["hash"], "ref": e.get("ref")}
                for e in backend.effects()
                if not (e["slot"].startswith("artifact:") and e.get("run_id") != run.id)
            }
        except Exception:  # noqa: BLE001 - a missing journal only costs a repeat
            ctx.effects = {}
    else:
        ctx.journal = False
    # Every task call's effect key derives from the lineage; the `once` calls an
    # earlier run of it left unfinished must not execute again unsettled.
    try:
        ctx.lineage = backend.lineage() or run.external_id
    except Exception:  # noqa: BLE001 - the run's own id is a lineage of its own
        ctx.lineage = run.external_id
    try:
        ctx.in_doubt = set(backend.in_doubt())
    except Exception:  # noqa: BLE001
        ctx.in_doubt = set()
    token = context.set_run(ctx)
    handler = run_logging.install(backend, run.id)
    logger = run_logging.get_run_logger()
    result = None
    run_info = _run_dict(ctx)
    try:
        try:
            backend.transition_run("Pending")
            backend.transition_run("Running")
        except RunRejected as exc:
            logger.warning("run %s not started: %s", run.name, exc)
            return None
        logger.info("run %s of flow %s started (pid %s)", run.name, flow.name, os.getpid())
        attempt = 0
        while True:
            try:
                with run_logging.capture_prints(flow.log_prints), _FlowTimeout(flow.timeout_seconds if backend.offline else None, logger):
                    result = flow.fn(**values)
                _wait_for_futures(ctx, logger)
                _record_result(ctx, result, logger)
                break
            except RunPaused as exc:
                # Waiting for a person, a time, an event, or a target: end the
                # attempt cleanly, no hooks; the server wakes the run.
                _wait_for_futures(ctx, logger)
                from ..inputs import pause_details

                try:
                    backend.transition_run("Paused", exc.name, exc.prompt, pause_details(exc))
                except RunRejected as rejected:
                    logger.warning("run %s could not pause: %s", run.name, rejected)
                    return None
                logger.info("run %s paused (%s): %s", run.name, exc.name or "input", exc.prompt)
                return None
            except Snooze as exc:
                _wait_for_futures(ctx, logger)
                from ..task_state import _snooze_count

                snoozes = _snooze_count(ctx)
                if backend.offline:
                    logger.info("run %s snoozed for %.1fs (%d so far)", run.name, exc.seconds, snoozes)
                    time.sleep(exc.seconds)
                    ctx.start_pass()
                    ctx.replaying = bool(ctx.checkpoints)
                    continue
                details = {
                    "prompt": "snooze", "reason": "snooze", "snoozes": snoozes, "index": ctx.next_input_index(),
                    "wake_at": int(time.time() * 1_000_000) + int(exc.seconds * 1_000_000), "seconds": exc.seconds,
                    "asked_at": int(time.time() * 1_000_000),
                }
                try:
                    backend.transition_run("Paused", "Sleeping", str(exc), details)
                except RunRejected as rejected:
                    logger.warning("run %s could not snooze: %s", run.name, rejected)
                    return None
                logger.info("run %s snoozed for %.1fs (%d so far)", run.name, exc.seconds, snoozes)
                return None
            except KeyboardInterrupt as exc:
                if backend.cancel_requested():
                    state = backend.transition_run("Cancelled", None, "cancelled", None)
                    logger.warning("run %s cancelled", run.name)
                    run_hooks(flow.on_cancellation, flow, run_info, state, logger)
                    return None
                backend.transition_run("Failed", None, "KeyboardInterrupt", _failure_details(exc))
                raise
            except BaseException as exc:
                _wait_for_futures(ctx, logger)
                timed_out = isinstance(exc, TimeoutError) and flow.timeout_seconds and "flow exceeded" in str(exc)
                if should_retry(
                    exc,
                    attempt,
                    retries=flow.retries,
                    retry_on=flow.retry_on,
                    retry_when=flow.retry_when,
                    timed_out=bool(timed_out),
                    logger=logger,
                ):
                    delay = retry_delay_for(flow.retry_delay, attempt)
                    attempt += 1
                    # The body runs again in this process: a new pass, so its
                    # task runs do not collide with the ones just recorded.
                    ctx.start_pass()
                    # Replaying a retry is opt-in: a retry usually exists because
                    # something upstream changed, so the default runs it all again.
                    ctx.replaying = flow.checkpoint is True and bool(ctx.checkpoints)
                    if flow.checkpoint is not True:
                        # Effects repeat where tasks do: a retry that executes
                        # everything again performs its effects again too.
                        ctx.effects.clear()
                    try:
                        backend.transition_run("Scheduled", "AwaitingRetry", _error_message(exc), {"attempt": attempt, "delay": delay, "retries": flow.retries, **_failure_details(exc)})
                    except RunRejected:
                        raise exc
                    logger.warning("run %s failed (%s); retry %d/%d in %.1fs", run.name, _error_message(exc), attempt, flow.retries, delay)
                    if delay > 0:
                        time.sleep(delay)
                    backend.transition_run("Running", "Retrying")
                    continue
                try:
                    if timed_out:
                        state = backend.transition_run("Failed", "TimedOut", _error_message(exc), _failure_details(exc))
                    else:
                        state = backend.transition_run("Failed", None, _error_message(exc), _failure_details(exc))
                except RunRejected:
                    state = {"type": "Failed", "name": "Failed", "message": _error_message(exc)}
                logger.error("run %s failed: %s", run.name, _error_message(exc))
                run_hooks(flow.on_failure, flow, run_info, state, logger)
                raise
        try:
            state = backend.transition_run("Completed")
        except RunRejected as exc:
            logger.warning("run %s completion rejected: %s", run.name, exc)
            return result
        logger.info("run %s completed", run.name)
        run_hooks(flow.on_completion, flow, run_info, state, logger)
        return result
    finally:
        try:
            runner.shutdown()
        except Exception:  # noqa: BLE001
            pass
        run_logging.uninstall(handler)
        context.reset_run(token)
        backend.flush()
        # A context snapshot can outlive the run: an event loop first created in
        # the body (`asyncio.get_event_loop()`, as Pydantic AI's `run_sync` does)
        # keeps one in its self-pipe handle for the life of the thread. Let it pin
        # a finished run, not the store and its lock.
        ctx.backend = None
        ctx.runner = None


def run_flow(flow, args: tuple, kwargs: dict) -> Any:
    """A flow call outside any run: execute offline, or hand off to a live server."""
    if context.current_run() is not None:
        # Nested flow calls execute inline within the enclosing run.
        values = flow.bind(args, kwargs)
        return flow.fn(**values)

    if _suppress_top_level_runs:
        print(
            f"cereyan: ignoring call to flow {flow.name!r} at import time ({_suppress_reason}); "
            "guard script-level calls with `if __name__ == '__main__':`",
            file=sys.stderr,
        )
        return None

    values = flow.bind(args, kwargs)
    try:
        store = get_store()
    except _core.StoreLocked as locked:
        return _handoff(flow, values, locked)

    flow_id = register_flow(store, flow)
    run_name = flow.render_run_name(values) or names.generate(store)
    if flow.unique is not None:
        run_id, external_id, conflict = store.create_run_unique(
            flow_id, run_name, flow.parameters_json(values), json.dumps(flow.tags), json.dumps(flow.unique.spec())
        )
        if conflict:
            print(f"cereyan: run {run_id} already holds the unique key of flow {flow.name!r}; not running again", file=sys.stderr)
            return None
    else:
        run_id, external_id = store.create_run(flow_id, run_name, flow.parameters_json(values), json.dumps(flow.tags))
    backend = StoreBackend(store, run_id)
    try:
        return execute_run(flow, values, backend, RunInfo(run_id, external_id, run_name))
    finally:
        backend.close()
        run_json = store.get_run(run_id)
        _set_outcome(json.loads(run_json) if run_json else None, json.loads(store.task_runs(run_id)))


def submit_later(flow, values: dict[str, Any], scheduled_time: int) -> dict:
    """Create a run of ``flow`` on the running server for ``scheduled_time``
    (microseconds), registering the flow when the server does not know it.
    Raises `CereyanError` when no server is live."""
    from .. import client as client_module

    server = client_module.find_server(_home_override)
    if server is None:
        raise CereyanError("a run for later needs a running server (start `cereyan serve`)")
    load_project_config(flow.source_dir)
    return server.submit(
        flow.project,
        flow.name,
        json.loads(flow.parameters_json(values)),
        name=flow.render_run_name(values),
        module=flow.module,
        source_dir=flow.source_dir,
        description=flow.description,
        parameter_schema=flow.schema,
        options=flow.options,
        flow_tags=flow.tags,
        flow_group=flow.declared_group,
        created_by="script",
        scheduled_time=scheduled_time,
    )


def _handoff(flow, values: dict[str, Any], locked: Exception) -> Any:
    """Submit the run to the server that holds the lock and follow it."""
    from .. import client as client_module

    server = client_module.find_server(_home_override)
    if server is None:
        raise CereyanError(
            f"{locked} No live server was found in server.json either; stop the other process or start `cereyan serve`."
        ) from None
    load_project_config(flow.source_dir)
    run_name = flow.render_run_name(values)
    run = server.submit(
        flow.project,
        flow.name,
        json.loads(flow.parameters_json(values)),
        name=run_name,
        module=flow.module,
        source_dir=flow.source_dir,
        description=flow.description,
        parameter_schema=flow.schema,
        options=flow.options,
        flow_tags=flow.tags,
        flow_group=flow.declared_group,
        created_by="script",
    )
    run = follow_run(server, run["id"])
    tasks = server.task_runs(run["id"])
    _set_outcome(run, tasks)
    if run["state"]["type"] != "Completed":
        raise RunFailed(run)
    return None


_LEVELS = {10: "DEBUG", 20: "INFO", 30: "WARNING", 40: "ERROR", 50: "CRITICAL"}


def _print_log_rows(rows, out) -> int:
    last = 0
    for row in rows:
        last = row["id"]
        stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(row["timestamp"] / 1_000_000))
        level = _LEVELS.get(row["level"], str(row["level"]))
        print(f"{stamp} {level:<7} {row['message']}", file=out)
    return last


def follow_run(server, run_id: int, out=None, poll: float = 0.2) -> dict:
    """Stream a server-side run's logs to the terminal until it ends."""
    out = out or sys.stderr
    after = 0
    while True:
        page = server.logs(run_id, after=after, limit=500)
        if page["items"]:
            after = _print_log_rows(page["items"], out)
        if page.get("next_cursor"):
            continue
        run = server.get_run(run_id)
        if _core.is_terminal(run["state"]["type"]):
            page = server.logs(run_id, after=after, limit=500)
            _print_log_rows(page["items"], out)
            return run
        time.sleep(poll)


# ---------------------------------------------------------------------------
# tasks


def render_resource_name(name: str, parameters: dict[str, Any]) -> str:
    """`api:{{ tenant }}` or `api:{tenant}` with the run's parameter filled in; an
    unknown name renders empty, as the server renders flow-level names."""
    import re

    def value(match):
        v = parameters.get(match.group(1).strip())
        if v is None:
            return ""
        return v if isinstance(v, str) else json.dumps(v)

    return re.sub(r"\{\{([^}]*)\}\}|\{([^{}]*)\}", lambda m: value(type("M", (), {"group": lambda self, i: m.group(1) if m.group(1) is not None else m.group(2)})()), name)


def _acquire_resources(run: context.RunContext, task, logger):
    """Task-level resources: lease through the server, or a local semaphore offline.
    Names are templates over the run's parameters, rendered here so the offline
    semaphores and the server's leases key on the same name."""
    if not task.resources:
        return None
    backend = run.backend
    rendered = {render_resource_name(name, run.parameters): amount for name, amount in task.resources.items()}
    return backend.acquire_resources(rendered, logger)


def _release_resources(run: context.RunContext, lease) -> None:
    if lease is not None:
        run.backend.release_resources(lease)


def _run_result_store(run: context.RunContext):
    """The result store of this process, made once per run rather than per task."""
    store = getattr(run, "_result_store", None)
    if store is None:
        store = run._result_store = result_store(resolved_home())
    return store


def _task_signature(task) -> inspect.Signature:
    """The task function's signature, inspected once and kept on the task."""
    signature = getattr(task, "_signature", None)
    if signature is None:
        signature = task._signature = inspect.signature(task.fn)
    return signature


def _bind_task_values(task, args: tuple, kwargs: dict) -> dict[str, Any]:
    try:
        bound = _task_signature(task).bind_partial(*args, **kwargs)
        return dict(bound.arguments)
    except TypeError:
        return dict(kwargs)


def _drive_generator(gen, logger):
    """Run a generator task: yielded futures or values are resolved and sent back."""
    try:
        sent = None
        while True:
            yielded = gen.send(sent)
            sent = resolve_futures(yielded)
    except StopIteration as stop:
        return stop.value


def _execute_task_body(run: context.RunContext, task, args: tuple, kwargs: dict, external_id: str, dynamic_key: str, logger) -> Any:
    """Run one task attempt including output, cache, timeout and generator handling."""
    values = _bind_task_values(task, args, kwargs)
    target = resolve_output(task.output, values)
    if target is not None and target.exists() and not run.force:
        logger.info("task %s skipped: output %r exists", task.name, target)
        run.backend.transition_task_run(external_id, "Completed", "Skipped", f"output exists: {target!r}", None)
        return target, True

    checkpointing = run.flow.checkpoint is not False
    input_hash = _hash_inputs(values) if checkpointing else None
    if run.replaying:
        replayed = _replay_checkpoint(run, task, dynamic_key, input_hash, logger)
        if replayed is not None:
            run.backend.transition_task_run(external_id, "Completed", "Replayed", replayed[1], None)
            return replayed[0], True

    store = None
    key = None
    if task.persist_result:
        store = _run_result_store(run)
        if task.cache:
            key = cache_key(task.key, task.fn, task.cache, values)
            hit, cached = store.read(key) if not run.force else (False, None)
            if hit:
                logger.info("task %s cached", task.name)
                run.backend.transition_task_run(external_id, "Completed", "Cached", f"cache key {key[:12]}", None)
                return cached, True
        if key is None:
            key = f"{run.external_id}-{external_id}"

    runner = run.runner
    if runner is None or type(runner).__name__ == "ThreadRunner" or not getattr(runner, "_process_only", False):
        result = runner.run_function(task, args, kwargs, task.timeout_seconds) if runner else task.fn(*args, **kwargs)
    else:
        result = runner.run_function(task, args, kwargs, task.timeout_seconds)
    if inspect.isgenerator(result):
        result = _drive_generator(result, logger)
    if store is not None and key is not None:
        store.write(key, result, task.serializer, task.cache_expires)
    checkpoint = (
        _write_checkpoint(run, task, dynamic_key, external_id, input_hash, result, logger,
                          stored=key if store is not None else None)
        if checkpointing else None
    )
    return result, checkpoint


def _replay_checkpoint(run: context.RunContext, task, dynamic_key: str, input_hash: str | None, logger):
    """The stored result for this call when the checkpoint matches, else None; a
    miss ends replay for the rest of the attempt."""
    entry = run.checkpoints.get(dynamic_key)
    if entry is None or entry.get("task_key") != task.key or entry.get("input_hash") != input_hash:
        run.stop_replaying()
        if entry is not None:
            logger.info("task %s diverged from its checkpoint; replay ends here", dynamic_key)
        return None
    ref = entry["result_ref"]
    # A reference that carries its result is named, not quoted.
    label = "inline" if ref.startswith("inline:") else ref[:24]
    hit, value = _run_result_store(run).read(ref)
    if not hit:
        run.stop_replaying()
        logger.info("task %s checkpoint %s is gone; replay ends here", dynamic_key, label)
        return None
    logger.info("task %s replayed from checkpoint", dynamic_key)
    return value, f"checkpoint {label}"


def _write_checkpoint(run: context.RunContext, task, dynamic_key: str, external_id: str, input_hash: str | None,
                      result, logger, stored: str | None = None) -> dict | None:
    """Persist the task's result as a checkpoint of the run; None when it cannot be.

    A small result travels inside the reference, to be kept in the store with the
    task run. A large one is a file: the one ``persist_result`` just wrote under
    ``stored``, when there is one, or a file of the checkpoint's own.
    """
    try:
        payload = encode(result, task.serializer)
    except Exception as exc:  # noqa: BLE001 - not every result can be stored
        logger.debug("task %s not checkpointed: %s", dynamic_key, exc)
        return None
    limit = run.flow.checkpoint_max_bytes
    if limit and len(payload) > limit:
        logger.debug("task %s not checkpointed: %d bytes exceeds checkpoint_max_bytes", dynamic_key, len(payload))
        return None
    if len(payload) <= INLINE_MAX:
        key = inline_ref(payload, task.serializer)
    elif stored is not None:
        key = stored
    else:
        key = checkpoint_key(run.external_id, external_id)
        try:
            _run_result_store(run).write_encoded(key, payload, task.serializer)
        except OSError as exc:
            logger.debug("task %s not checkpointed: %s", dynamic_key, exc)
            return None
    # Kept in memory only where this process can replay it: a retry of a flow
    # that asked for `checkpoint=True`, or an offline run that snoozes and goes
    # round again. An engine's run otherwise replays from what the server hands
    # the next attempt, and holding every checkpoint of a wide run costs about a
    # kilobyte a task for nothing.
    if run.flow.checkpoint is True or getattr(run.backend, "offline", False):
        run.record_checkpoint(dynamic_key, task.key, input_hash or "", key)
    return {"input_hash": input_hash, "result_ref": key}


def _run_task_attempts(run: context.RunContext, task, args: tuple, kwargs: dict, external_id: str, dynamic_key: str,
                       settled: tuple[str, Any] | None = None) -> Any:
    backend = run.backend
    logger = run_logging.get_run_logger()
    ctx = context.TaskRunContext(id=external_id, name=task.name, task_key=task.key, dynamic_key=dynamic_key,
                                 lineage=run.lineage)
    token = context.set_task_run(ctx)
    once = getattr(task, "once", False)
    lease = None
    try:
        lease = _acquire_resources(run, task, logger)
        backend.transition_task_run(external_id, "Running")
        if once and not backend.report_ahead():
            # Unless the server knows the call started, a crash during it would
            # look like a call that never ran, and the rerun would run it again.
            raise CereyanError(f"task {dynamic_key} is once=True and its start could not be reported; not executing")
        logger.debug("task %s started", dynamic_key)
        if _in_doubt(run, task, dynamic_key):
            how = "answer"
            if settled is None:
                found = _probe(task, args, kwargs, dynamic_key, logger)
                if found is effects.NOT_DONE:
                    settled = ("run_again", None)
                elif found is not _NO_ANSWER:
                    settled, how = ("happened", found), "probe"
            if settled is None:
                try:
                    settled = effects.settle(run, task, dynamic_key)
                except RunPaused:
                    backend.transition_task_run(external_id, "Cancelled", None, "in doubt: asked", None)
                    raise
                except TaskInDoubt as exc:
                    backend.transition_task_run(external_id, "Failed", None, str(exc), _failure_details(exc))
                    raise
            if settled[0] == "happened":
                return _recover(run, task, args, kwargs, external_id, dynamic_key, settled[1], how, logger)
            logger.info("task %s was in doubt and runs again", dynamic_key)
        attempt = 0
        while True:
            try:
                if attempt > 0 and once and task.probe is not None:
                    # The failed attempt may still have taken effect: ask the probe first.
                    found = task.probe(*args, **kwargs)
                    if found is not effects.NOT_DONE:
                        return _recover(run, task, args, kwargs, external_id, dynamic_key, found, "probe", logger)
                with run_logging.capture_prints(task.log_prints):
                    result, outcome = _execute_task_body(run, task, args, kwargs, external_id, dynamic_key, logger)
                if outcome is True:
                    return result
                details = {"checkpoint": outcome} if outcome else None
                state = backend.transition_task_run(external_id, "Completed", None, None, details)
                logger.debug("task %s completed", dynamic_key)
                run_hooks(task.on_completion, task, _run_dict(run), state, logger)
                return result
            except BaseException as exc:
                if isinstance(exc, (RunPaused, Snooze)):
                    backend.transition_task_run(external_id, "Cancelled", None, "snoozed" if isinstance(exc, Snooze) else "paused", None)
                    raise
                cancelled = isinstance(exc, (KeyboardInterrupt, TaskCancelled)) and backend.cancel_requested()
                timed_out = isinstance(exc, TimeoutError) and task.timeout_seconds and "exceeded" in str(exc)
                if cancelled:
                    state = backend.transition_task_run(external_id, "Cancelled", None, "cancelled", None)
                    run_hooks(task.on_cancellation, task, _run_dict(run), state, logger)
                    raise
                if should_retry(
                    exc,
                    attempt,
                    retries=task.retries,
                    retry_on=task.retry_on,
                    retry_when=task.retry_when,
                    timed_out=bool(timed_out),
                    logger=logger,
                ):
                    delay = retry_delay_for(task.retry_delay, attempt)
                    attempt += 1
                    backend.transition_task_run(
                        external_id, "Scheduled", "AwaitingRetry", _error_message(exc), {"attempt": attempt, "delay": delay, "retries": task.retries, **_failure_details(exc)}
                    )
                    logger.warning("task %s failed (%s); retry %d/%d in %.1fs", dynamic_key, _error_message(exc), attempt, task.retries, delay)
                    if delay > 0:
                        time.sleep(delay)
                    backend.transition_task_run(external_id, "Running", "Retrying")
                    continue
                name = "TimedOut" if timed_out else None
                state = backend.transition_task_run(external_id, "Failed", name, _error_message(exc), _failure_details(exc))
                logger.error("task %s failed: %s", dynamic_key, _error_message(exc))
                run_hooks(task.on_failure, task, _run_dict(run), state, logger)
                raise
    finally:
        if once:
            # The outcome reaches the server before the run moves on, so a crash
            # from here on finds the call finished, not in doubt.
            try:
                backend.report_ahead()
            except Exception:  # noqa: BLE001
                pass
        _release_resources(run, lease)
        context.reset_task_run(token)


_NO_ANSWER = object()


def _probe(task, args: tuple, kwargs: dict, dynamic_key: str, logger):
    """What a `once` task's probe says about an in-doubt call: a result,
    `NOT_DONE`, or `_NO_ANSWER` when there is no probe or it raised."""
    if task.probe is None:
        return _NO_ANSWER
    try:
        return task.probe(*args, **kwargs)
    except Exception as exc:  # noqa: BLE001 - a failing probe means a person decides
        logger.warning("task %s: probe raised %s; asking instead", dynamic_key, _error_message(exc))
        return _NO_ANSWER


@dataclass
class _Unit:
    """What the task-run helpers read from a task, for a unit that has no `@task`."""

    name: str
    key: str
    serializer: str
    once: bool = False


async def run_async_unit(
    name: str,
    key: str,
    body,
    *,
    input_hash: str | None,
    serializer: str = "json",
    retries: int = 0,
    retry_delay: Any = None,
    timeout: float | None = None,
    once: bool = False,
    probe=None,
    defer=None,
    summarize=None,
) -> Any:
    """Run ``body()``, a coroutine factory, as one task run on the caller's event loop.

    The async counterpart of `_run_task_attempts` for integrations whose work is
    already a coroutine on a running loop, such as a Pydantic AI agent's model
    requests and tool calls. It records the same task run, replays the same
    checkpoints and retries by the same rules, but awaits the body where it is
    instead of handing it to the run's runner. Not public API: there is no
    `async def` task yet.

    ``summarize(result)`` may return a dict recorded as the task run's
    ``details.summary``, so the UI can show what a unit did without decoding
    the integration's own result format.

    ``once`` gives the unit `task-effects`' guarantees: its start and outcome are
    reported to the server before the body runs and before the caller continues,
    and a call an earlier run of the lineage left unfinished is in doubt. An
    in-doubt call is settled without running the body: ``probe()`` (sync or
    async) returns the unit's result, or ``NOT_DONE`` to run it; otherwise, or
    when the probe raises, ``defer()`` gives the result that hands the decision
    to the caller. Both are the integration's own encoded results.

    The task run and its dynamic key are taken before the first ``await``, so
    units started together with `asyncio.gather` are numbered in the order they
    were called, whatever order they finish in, and a replay finds them again.
    """
    import asyncio  # only async units need it; an engine starts without it
    run = context.current_run()
    if run is None or run.backend is None:
        raise CereyanError(f"unit {name!r} needs a run in progress")
    unit = _Unit(name=name, key=key, serializer=serializer, once=once)
    external_id, dynamic_key = _create_task_run(run, unit, [])
    backend = run.backend
    logger = run_logging.get_run_logger()
    token = context.set_task_run(context.TaskRunContext(id=external_id, name=name, task_key=key, dynamic_key=dynamic_key,
                                                        unit=True, lineage=run.lineage))
    try:
        checkpointing = run.flow.checkpoint is not False
        input_hash = input_hash if checkpointing else None
        if run.replaying:
            replayed = _replay_checkpoint(run, unit, dynamic_key, input_hash, logger)
            if replayed is not None:
                backend.transition_task_run(external_id, "Completed", "Replayed", replayed[1], None)
                return replayed[0]
        backend.transition_task_run(external_id, "Running")
        if once and not await asyncio.to_thread(backend.report_ahead):
            message = f"unit {dynamic_key} is once and its start could not be reported; not executing"
            backend.transition_task_run(external_id, "Failed", None, message, None)
            raise CereyanError(message)
        logger.debug("task %s started", dynamic_key)
        if once and dynamic_key in run.in_doubt:
            try:
                settled = await _settle_unit(dynamic_key, probe, defer, logger)
            except TaskInDoubt as exc:
                backend.transition_task_run(external_id, "Failed", None, str(exc), _failure_details(exc))
                raise
            if settled is not None:
                how, result = settled
                checkpoint = _write_checkpoint(run, unit, dynamic_key, external_id, input_hash, result, logger) if checkpointing else None
                details = {"recovered": "probe"} if how == "probe" else {"in_doubt": "deferred"}
                if checkpoint:
                    details["checkpoint"] = checkpoint
                if how == "probe":
                    backend.transition_task_run(external_id, "Completed", "Recovered", "recovered by probe", details)
                    logger.info("task %s recovered by its probe without executing", dynamic_key)
                else:
                    backend.transition_task_run(external_id, "Completed", None, "in doubt: deferred to the caller", details)
                    logger.info("task %s was in doubt; deferred to the caller without executing", dynamic_key)
                return result
            logger.info("task %s was in doubt and runs again", dynamic_key)
        attempt = 0
        while True:
            deadline = None
            try:
                if timeout:
                    async with asyncio.timeout(timeout) as deadline:
                        result = await body()
                else:
                    result = await body()
            except BaseException as exc:
                if isinstance(exc, (RunPaused, Snooze)):
                    backend.transition_task_run(external_id, "Cancelled", None, "snoozed" if isinstance(exc, Snooze) else "paused", None)
                    raise
                cancelled = isinstance(exc, asyncio.CancelledError) or (
                    isinstance(exc, (KeyboardInterrupt, TaskCancelled)) and backend.cancel_requested()
                )
                if cancelled:
                    backend.transition_task_run(external_id, "Cancelled", None, "cancelled", None)
                    raise
                timed_out = deadline is not None and deadline.expired()
                if should_retry(exc, attempt, retries=retries, retry_on=None, timed_out=timed_out, logger=logger):
                    delay = retry_delay_for(retry_delay, attempt)
                    attempt += 1
                    backend.transition_task_run(
                        external_id, "Scheduled", "AwaitingRetry", _error_message(exc), {"attempt": attempt, "delay": delay, "retries": retries, **_failure_details(exc)}
                    )
                    logger.warning("task %s failed (%s); retry %d/%d in %.1fs", dynamic_key, _error_message(exc), attempt, retries, delay)
                    if delay > 0:
                        await asyncio.sleep(delay)
                    backend.transition_task_run(external_id, "Running", "Retrying")
                    continue
                message = f"task exceeded its {timeout:g}s timeout" if timed_out else _error_message(exc)
                backend.transition_task_run(external_id, "Failed", "TimedOut" if timed_out else None, message, _failure_details(exc))
                logger.error("task %s failed: %s", dynamic_key, message)
                raise
            checkpoint = _write_checkpoint(run, unit, dynamic_key, external_id, input_hash, result, logger) if checkpointing else None
            details: dict[str, Any] = {"checkpoint": checkpoint} if checkpoint else {}
            if summarize is not None:
                try:
                    summary = summarize(result)
                    if summary:
                        details["summary"] = summary
                except Exception as exc:  # noqa: BLE001 - a summary is a convenience, never a failure
                    logger.debug("task %s: no summary: %s", dynamic_key, exc)
            backend.transition_task_run(external_id, "Completed", None, None, details or None)
            logger.debug("task %s completed", dynamic_key)
            return result
    finally:
        if once:
            # The outcome reaches the server before the caller continues.
            try:
                await asyncio.to_thread(backend.report_ahead)
            except Exception:  # noqa: BLE001
                pass
        context.reset_task_run(token)


async def _settle_unit(dynamic_key: str, probe, defer, logger) -> tuple[str, Any] | None:
    """How an in-doubt unit ends without running: ``("probe", result)``,
    ``("deferred", result)``, or None to run it."""
    if probe is not None:
        try:
            found = probe()
            if inspect.isawaitable(found):
                found = await found
        except Exception as exc:  # noqa: BLE001 - a failing probe hands the decision on
            logger.warning("task %s: probe raised %s; deferring instead", dynamic_key, _error_message(exc))
        else:
            if found is effects.NOT_DONE:
                return None
            return "probe", found
    if defer is None:
        raise TaskInDoubt(f"{dynamic_key} was interrupted in an earlier run and may have taken effect, "
                          "and nothing can settle it here")
    return "deferred", defer()


def _create_task_run(run: context.RunContext, task, parents: list[str]):
    dynamic_key = run.next_dynamic_key(task.name)
    external_id, _row = run.backend.create_task_run(task.name, task.key, dynamic_key, parents, run.pass_,
                                                    getattr(task, "once", False))
    run.backend.transition_task_run(external_id, "Pending")
    return external_id, dynamic_key


def run_task(task, args: tuple, kwargs: dict, wait_for=None) -> Any:
    """A direct task call: waits for upstream futures, then runs inline."""
    run = context.current_run()
    assert run is not None and run.backend is not None
    upstream = collect_futures(args, kwargs, wait_for)
    external_id, dynamic_key = _create_task_run(run, task, [f.external_id for f in upstream])
    failed = _wait_upstream(upstream)
    if failed is not None:
        run.backend.transition_task_run(external_id, "Failed", None, "upstream task failed", {"upstream": failed.dynamic_key})
        raise UpstreamFailed(f"upstream task {failed.dynamic_key} failed")
    args = tuple(resolve_futures(a) for a in args)
    kwargs = {k: resolve_futures(v) for k, v in kwargs.items()}
    settled = _settle_on_body(run, task, external_id, dynamic_key)
    return _run_task_attempts(run, task, args, kwargs, external_id, dynamic_key, settled)


def _in_doubt(run: context.RunContext, task, dynamic_key: str) -> bool:
    return getattr(task, "once", False) and dynamic_key in run.in_doubt


def _settle_on_body(run: context.RunContext, task, external_id: str, dynamic_key: str):
    """Settle an in-doubt call that has no probe before it runs: the answer, or a pause.

    A call with a probe is settled by the probe, on the task's own thread.
    """
    if not _in_doubt(run, task, dynamic_key) or task.probe is not None:
        return None
    try:
        return effects.settle(run, task, dynamic_key)
    except RunPaused:
        run.backend.transition_task_run(external_id, "Cancelled", None, "in doubt: asked", None)
        run.backend.report_ahead()
        raise
    except TaskInDoubt as exc:
        run.backend.transition_task_run(external_id, "Failed", None, str(exc), _failure_details(exc))
        run.backend.report_ahead()
        raise


def _recover(run: context.RunContext, task, args: tuple, kwargs: dict, external_id: str, dynamic_key: str, value: Any,
             how: str, logger) -> Any:
    """Complete an in-doubt call from what its probe found or a person answered, without executing.

    The value is checkpointed like a result, so a later crash replays it.
    """
    checkpoint = None
    if run.flow.checkpoint is not False:
        input_hash = _hash_inputs(_bind_task_values(task, args, kwargs))
        checkpoint = _write_checkpoint(run, task, dynamic_key, external_id, input_hash, value, logger)
    details = {"recovered": how}
    if checkpoint:
        details["checkpoint"] = checkpoint
    state = run.backend.transition_task_run(external_id, "Completed", "Recovered",
                                            f"recovered by {how}", details)
    logger.info("task %s recovered by its %s without executing", dynamic_key, how)
    run_hooks(task.on_completion, task, _run_dict(run), state, logger)
    return value


def _wait_upstream(futures: list[Future]):
    for f in futures:
        try:
            f.wait()
            f.result()
        except BaseException:  # noqa: BLE001
            return f
    return None


def submit_task(task, args: tuple, kwargs: dict, wait_for=None) -> Future:
    run = context.current_run()
    assert run is not None and run.backend is not None and run.runner is not None
    upstream = collect_futures(args, kwargs, wait_for)
    external_id, dynamic_key = _create_task_run(run, task, [f.external_id for f in upstream])
    # An in-doubt call without a probe is settled here, on the flow body's
    # thread, where a question can pause the run; the task's own thread cannot.
    settled = _settle_on_body(run, task, external_id, dynamic_key)
    future = Future(task, external_id, dynamic_key)
    future._runner = run.runner
    run.futures.append(future)

    def body():
        failed = _wait_upstream(upstream)
        if failed is not None:
            run.backend.transition_task_run(external_id, "Failed", None, "upstream task failed", {"upstream": failed.dynamic_key})
            raise UpstreamFailed(f"upstream task {failed.dynamic_key} failed")
        resolved_args = tuple(resolve_futures(a) for a in args)
        resolved_kwargs = {k: resolve_futures(v) for k, v in kwargs.items()}
        return _run_task_attempts(run, task, resolved_args, resolved_kwargs, external_id, dynamic_key, settled)

    inner = run.runner.submit(body)

    def done(f):
        try:
            future._set_result(f.result())
        except BaseException as exc:  # noqa: BLE001
            future._set_exception(exc)

    inner.add_done_callback(done)
    return future
