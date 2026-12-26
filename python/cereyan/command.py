"""Run an external program from a flow, a task or a code rule.

``run`` starts a program, streams what it prints to the run's log while it
runs, decides the outcome from its exit code by a table, and can turn JSON
lines it prints into events. ``Tool`` binds a program and those settings once,
for a lane of flows that all call the same binary::

    from cereyan import Abort, command, flow

    POLL = command.Tool(
        "/opt/lane/bin/poll",
        env={"PATH": "/usr/bin:/bin"},
        exit_codes={3: command.OK, 2: Abort},
    )

    @flow
    def watch():
        return POLL.run("--moves", events="account.{kind}").events

A program that runs for a long time can say what it has safely handed over:
with ``ack="mark"``, a line ``{"mark": 12}`` is written back as ``12`` on its
standard input once every event printed before it has reached the server, so
the program saves its place only past what cereyan holds.

When the run is cancelled or times out, or the call's own ``timeout`` passes,
the program's standard input is closed, it is sent SIGTERM, and it is killed
``grace`` seconds later if it is still running.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Sequence, Union

from .exceptions import CereyanError

__all__ = ["OK", "CommandFailed", "TimedOut", "Result", "Tool", "run"]

# How many lines of output a failure's message carries.
KEPT = 40
# How many unconsumed lines of standard output a result keeps.
RESULT_LINES = 1000
# How often the wait checks for a cancel or a timeout, in seconds.
POLL = 0.05

# The grace of every program being followed now, by session.
_graces: dict[int, float] = {}

Events = Union[str, Callable[[dict], "tuple[str, dict] | None"], None]


class _Ok:
    """The table value for an exit code that is success."""

    def __repr__(self) -> str:
        return "command.OK"


OK = _Ok()
"""Map an exit code to this in ``exit_codes`` to make it success."""


class CommandFailed(CereyanError):
    """A program ended with an exit code its table does not count as success.

    Attributes:
        program (str): The program that ran.
        code (int | None): Its exit code; ``None`` when it was stopped.
        output (str): Its last lines of standard output and error, in order.
    """

    def __init__(self, message: str, *, program: str = "", code: int | None = None, output: str = "") -> None:
        super().__init__(message)
        self.program = program
        self.code = code
        self.output = output


class TimedOut(CommandFailed):
    """A program ran past the ``timeout`` it was given and was stopped."""


@dataclass(frozen=True)
class Result:
    """What a program that ended with success left behind.

    Attributes:
        program (str): The program that ran.
        code (int): Its exit code.
        output (str): The lines of standard output that were not taken as
            events or marks, up to the last 1,000.
        events (int): How many events its output recorded.
    """

    program: str
    code: int
    output: str
    events: int


def run(
    argv: Sequence[Any],
    *,
    env: Mapping[str, str] | None = None,
    cwd: str | os.PathLike | None = None,
    stdin: str | None = None,
    exit_codes: Mapping[int, Any] | None = None,
    events: Events = None,
    ack: str | None = None,
    timeout: float | None = None,
    grace: float = 5.0,
) -> Result:
    """Run a program to its end and return what it left, or raise by its exit code.

    Args:
        argv: The program and its arguments; each is turned into a string.
        env: Exactly the environment the program gets, nothing inherited.
            ``None`` passes on the calling process's environment.
        cwd: The program's working directory; the caller's when ``None``.
        stdin: Text written to the program's standard input, which is then
            closed. Without it the program reads nothing.
        exit_codes: What each exit code means: ``command.OK`` for success, or
            an exception class to raise, such as ``cereyan.Abort`` for a failure
            no retry can help. Exit 0 is success unless the table says otherwise.
        events: Turn JSON objects printed one per line into events: a template
            such as ``"account.{kind}"`` formatted with the object, which is
            the payload, or a function given the object that returns
            ``(name, payload)``, or ``None`` to leave the line to the log.
        ack: A key that marks a line as a mark: its value is written back on
            the program's standard input once the events before it are held.
            Not with ``stdin``.
        timeout: Stop the program after this many seconds and raise
            ``TimedOut``.
        grace: Seconds between SIGTERM and SIGKILL when the program is stopped.

    Returns:
        A ``Result`` when the exit code is success.

    Raises:
        CommandFailed: The exit code is not success and the table names no
            exception for it.
        TimedOut: The program ran past ``timeout``.
        ValueError: Both ``stdin`` and ``ack`` were given.
    """
    if stdin is not None and ack is not None:
        raise ValueError("stdin and ack cannot be given together: ack keeps the program's input open for marks")
    import subprocess

    args = [os.fspath(a) if isinstance(a, os.PathLike) else str(a) for a in argv]
    program = os.path.basename(args[0]) if args else ""
    process = subprocess.Popen(
        args,
        cwd=os.fspath(cwd) if cwd is not None else None,
        env=dict(env) if env is not None else None,
        stdin=subprocess.PIPE if (stdin is not None or ack is not None) else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return _Session(process, program, events, ack, timeout, grace).follow(stdin, exit_codes)


class Tool:
    """A program with the settings every call to it shares.

    Keyword arguments are the defaults of ``run`` for this program; a call to
    ``Tool.run`` can override any of them.

    Args:
        program: The program to run.
        *args: Arguments every call starts with.
        **defaults: Defaults for ``run``'s keyword arguments.
    """

    def __init__(self, program: str | os.PathLike, *args: Any, **defaults: Any) -> None:
        self.program = os.fspath(program)
        self.args = list(args)
        self.defaults = defaults

    def run(self, *args: Any, **overrides: Any) -> Result:
        """Run the program with this call's arguments after the bound ones.

        Args:
            *args: Arguments for this call.
            **overrides: Keyword arguments of ``run`` that replace the defaults.

        Returns:
            The ``Result`` of ``run``.
        """
        return run([self.program, *self.args, *args], **{**self.defaults, **overrides})

    def __repr__(self) -> str:
        return f"Tool({self.program!r})"


def longest_grace() -> float:
    """The longest ``grace`` of the programs running now; 0 without any."""
    return max(list(_graces.values()), default=0.0)


class _Session:
    """One program, read on two threads and handled on the caller's."""

    def __init__(self, process, program: str, events: Events, ack: str | None, timeout: float | None,
                 grace: float) -> None:
        import queue

        self.process = process
        self.program = program
        self.events = events
        self.ack = ack
        self.deadline = time.monotonic() + timeout if timeout else None
        self.timeout = timeout
        self.grace = grace
        self.lines: queue.Queue = queue.Queue()
        self.tail: deque[str] = deque(maxlen=KEPT)
        self.kept: deque[str] = deque(maxlen=RESULT_LINES)
        self.recorded = 0
        self.logger = _logger()
        self.backend = _backend()
        for name, stream in (("out", process.stdout), ("err", process.stderr)):
            threading.Thread(target=self._read, args=(name, stream), daemon=True,
                             name=f"cereyan-command-{name}").start()

    def _read(self, name: str, stream) -> None:
        try:
            for raw in iter(stream.readline, b""):
                self.lines.put((name, raw.decode("utf-8", "replace").rstrip("\r\n")))
        except (OSError, ValueError):
            pass
        finally:
            self.lines.put((name, None))

    def follow(self, stdin: str | None, exit_codes: Mapping[int, Any] | None) -> Result:
        import queue

        _graces[id(self)] = self.grace
        try:
            if stdin is not None:
                threading.Thread(target=self._feed, args=(stdin,), daemon=True).start()
            open_streams = 2
            while open_streams:
                try:
                    name, line = self.lines.get(timeout=POLL)
                except queue.Empty:
                    self._check()
                    continue
                if line is None:
                    open_streams -= 1
                elif name == "out":
                    self._out(line)
                else:
                    self.tail.append(line)
                    self.logger.warning("%s", line)
                self._check()
            while self.process.poll() is None:
                self._check()
                time.sleep(POLL)
        except BaseException:
            self._stop()
            raise
        finally:
            _graces.pop(id(self), None)
        return self._outcome(self.process.returncode, exit_codes)

    def _feed(self, text: str) -> None:
        try:
            self.process.stdin.write(text.encode())
            self.process.stdin.close()
        except (BrokenPipeError, OSError, ValueError):
            pass

    def _out(self, line: str) -> None:
        message = _json_object(line) if (self.events is not None or self.ack is not None) else None
        if message is not None:
            if self.ack is not None and self.ack in message:
                self._acknowledge(message[self.ack])
                return
            event = self._event(message, line)
            if event is not None:
                from .events import emit_event

                emit_event(*event)
                self.recorded += 1
                return
        self.tail.append(line)
        self.kept.append(line)
        self.logger.info("%s", line)

    def _event(self, message: dict, line: str) -> tuple[str, dict] | None:
        if self.events is None:
            return None
        if callable(self.events):
            return self.events(message)
        try:
            return self.events.format_map(message), message
        except (KeyError, IndexError, ValueError, AttributeError):
            return None

    def _acknowledge(self, mark: Any) -> None:
        # Everything recorded so far reaches the server before the program is
        # told it may save its place past it.
        if self.backend is not None and not self.backend.report_ahead():
            self._check()
            raise CereyanError(f"the events before mark {mark!r} could not be confirmed as stored; not acknowledging it")
        try:
            self.process.stdin.write(f"{mark}\n".encode())
            self.process.stdin.flush()
        except (BrokenPipeError, OSError, ValueError):
            pass  # the program has ended; its exit code says how

    def _check(self) -> None:
        from .runners import body_abandoned

        # A task body on its own thread is given up on when its task times out
        # or a cancel interrupts the run, which can end the run, and its cancel
        # flag, before this thread looks.
        if body_abandoned() or (self.backend is not None and self.backend.cancel_requested()):
            from . import context
            from .engine.runner import TaskCancelled

            # The runner counts either as a cancel while the run is cancelling;
            # a task body runs on its own thread, where no interrupt arrives.
            raise TaskCancelled() if context.current_task_run() is not None else KeyboardInterrupt()
        if self.deadline is not None and time.monotonic() >= self.deadline:
            self._stop()
            raise TimedOut(
                f"{self.program} ran past its timeout of {self.timeout:g} s\n" + "\n".join(self.tail),
                program=self.program, code=None, output="\n".join(self.tail),
            )

    def _stop(self) -> None:
        process = self.process
        if process.stdin is not None:
            try:
                process.stdin.close()
            except (OSError, ValueError):
                pass
        if process.poll() is not None:
            return
        import subprocess

        # The engine's own cancel interrupt can land while this waits out the
        # grace: the kill below happens whatever interrupts the wait.
        try:
            if os.name != "nt":
                process.terminate()
                process.wait(timeout=self.grace)
        except subprocess.TimeoutExpired:
            pass
        finally:
            if process.poll() is None:
                process.kill()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:  # pragma: no cover - a process SIGKILL cannot end
                    pass

    def _outcome(self, code: int, exit_codes: Mapping[int, Any] | None) -> Result:
        table: dict[int, Any] = {0: OK, **dict(exit_codes or {})}
        value = table.get(code)
        output = "\n".join(self.tail)
        if value is OK:
            return Result(program=self.program, code=code, output="\n".join(self.kept), events=self.recorded)
        message = f"{self.program} exited {code}" + (f"\n{output}" if output else "")
        if value is None:
            raise CommandFailed(message, program=self.program, code=code, output=output)
        if isinstance(value, type) and issubclass(value, CommandFailed):
            raise value(message, program=self.program, code=code, output=output)
        if isinstance(value, type) and issubclass(value, BaseException):
            raise value(message)
        raise TypeError(f"exit_codes[{code}] is {value!r}: use command.OK or an exception class")


def _json_object(line: str) -> dict | None:
    text = line.strip()
    if not text.startswith("{"):
        return None
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _logger() -> logging.Logger:
    from . import context

    if context.current_run() is not None:
        from .logging import get_run_logger

        return get_run_logger()
    return logging.getLogger("cereyan.command")


def _backend():
    """The current run's backend, for its cancel flag and its flush; ``None``
    outside a run, where events are stored as they are emitted."""
    from . import context

    run = context.current_run()
    return getattr(run, "backend", None) if run is not None else None
