"""Stop what a cancelled run left running.

The cancel raises in the flow, which stops the program it was waiting for and
not a program that one started in turn. The engine goes on to its next run, so
nothing else would stop it either, and the run's resources are free for the next
run as soon as this one is over. So it is done before the run's end is reported.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import threading
import time

from .. import _core, command

# Seconds between SIGTERM and SIGKILL, or longer when the run was stopped in a
# `command.run` with a longer grace of its own.
GRACE = 5.0


def _helpers() -> set[int]:
    """Processes Python's multiprocessing keeps for this engine, not the run."""
    pids = set()
    for name, holder, attribute in (
        ("multiprocessing.resource_tracker", "_resource_tracker", "_pid"),
        ("multiprocessing.forkserver", "_forkserver", "_forkserver_pid"),
    ):
        pid = getattr(getattr(sys.modules.get(name), holder, None), attribute, None)
        if pid:
            pids.add(pid)
    return pids


def _running(since: int) -> list[int]:
    keep = _helpers()
    return [pid for pid in _core.started_since(since) if pid not in keep]


def _signal(pid: int, sig: int) -> None:
    try:
        os.kill(pid, sig)
    except OSError:
        pass  # gone since it was listed


def _stop(since: int, grace: float) -> None:
    asked: set[int] = set()
    deadline = time.monotonic() + grace
    while (pids := _running(since)) and time.monotonic() < deadline:
        # Listed again each time: a program may start another as it stops.
        for pid in pids:
            if pid not in asked:
                asked.add(pid)
                _signal(pid, signal.SIGTERM)
        time.sleep(0.02)
    killed = time.monotonic() + 2.0
    while (pids := _running(since)) and time.monotonic() < killed:
        for pid in pids:
            _signal(pid, signal.SIGKILL)
        time.sleep(0.02)
    if asked:
        logging.getLogger("cereyan.run").warning("stopped %d program(s) the cancelled run left running", len(asked))


def stop_started_since(since: int) -> None:
    """Stop the programs in this engine's process group that started at or after
    ``since`` (from ``_core.start_clock``), and return once they are gone."""
    if not _running(since):
        return
    grace = max(GRACE, command.longest_grace())
    # On a thread of its own: the cancel's interrupt goes to the main thread and
    # may arrive only now, when the flow noticed the cancel by itself.
    worker = threading.Thread(target=_stop, args=(since, grace), daemon=True, name="cereyan-stop-leftovers")
    worker.start()
    while worker.is_alive():
        try:
            worker.join()
        except KeyboardInterrupt:
            pass
