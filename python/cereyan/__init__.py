"""Cereyan: a minimal, local-first orchestrator for Python data pipelines."""

from __future__ import annotations

from ._core import StoreLocked, TransitionRejected
from . import client, runtime
from .apps import App, get_default_app
from .exceptions import Abort, CereyanError, ParameterError, TaskInDoubt
from .effects import NOT_DONE
from .flows import Flow, flow, Unique
from .logging import get_run_logger
from . import artifacts, command, events, states, task_state
from .events import emit_event
from .attributes import set_attributes
from .inputs import receive, wait_for_input, publish_state
from .waits import Snooze, WaitTimeout, sleep, sleep_until, wait_for_event, wait_for_target
from .results import INPUTS, SOURCE, CachePolicy
from .routes import HTTPError, Request, Response
from .runners import Future, ProcessRunner, ThreadRunner
from .schedules import Continuous, Cron, Interval, RRule, exponential
from .targets import LocalTarget, Target
from .tasks import Task, task
from .variables import Variable

__version__ = "3.6.0"

__all__ = [
    "receive",
    "wait_for_input",
    "publish_state",
    "set_attributes",
    "App",
    "CachePolicy",
    "Abort",
    "CereyanError",
    "NOT_DONE",
    "TaskInDoubt",
    "Continuous",
    "Cron",
    "Future",
    "INPUTS",
    "Interval",
    "Snooze",
    "WaitTimeout",
    "sleep",
    "sleep_until",
    "wait_for_event",
    "wait_for_target",
    "task_state",
    "Unique",
    "LocalTarget",
    "ProcessRunner",
    "RRule",
    "SOURCE",
    "Target",
    "ThreadRunner",
    "Variable",
    "artifacts",
    "command",
    "emit_event",
    "events",
    "exponential",
    "Flow",
    "HTTPError",
    "Request",
    "Response",
    "client",
    "ParameterError",
    "StoreLocked",
    "Task",
    "TransitionRejected",
    "flow",
    "get_default_app",
    "get_run_logger",
    "runtime",
    "states",
    "task",
]


def __getattr__(name: str):
    if name == "app":
        return get_default_app()
    raise AttributeError(name)
