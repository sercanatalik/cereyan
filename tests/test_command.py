"""cereyan.command: running a program from a flow, a task or a rule."""

from __future__ import annotations

import json
import os
import sys

import pytest

from cereyan import Abort, App, command, flow, task
from cereyan.exceptions import CereyanError

PY = sys.executable


def py(code: str) -> list[str]:
    """A program: this interpreter running ``code``."""
    return [PY, "-c", code]


def events(store, name=None):
    return json.loads(store.query_events(json.dumps({"name": name, "limit": 100, "ascending": True})))["items"]


# -- environment and working directory --------------------------------------


def test_env_given_is_exactly_the_environment(monkeypatch):
    monkeypatch.setenv("API_TOKEN", "secret")
    show = py("import os; print(os.environ.get('API_TOKEN', '-'), os.environ.get('ONLY', '-'))")
    assert command.run(show, env={"ONLY": "1", "SYSTEMROOT": os.environ.get("SYSTEMROOT", "")}).output == "- 1"
    assert command.run(show).output == "secret -"


def test_cwd_is_honoured(tmp_path):
    assert command.run(py("import os; print(os.getcwd())"), cwd=tmp_path).output == str(tmp_path.resolve())


# -- output -----------------------------------------------------------------


def test_output_is_logged_by_stream_outside_a_run(caplog):
    caplog.set_level("INFO", logger="cereyan.command")
    command.run(py("import sys; print('to out'); print('to err', file=sys.stderr)"))
    levels = {(r.levelname, r.getMessage()) for r in caplog.records if r.name == "cereyan.command"}
    assert ("INFO", "to out") in levels and ("WARNING", "to err") in levels


def test_a_flood_on_one_stream_does_not_block_the_other():
    flood = py("import sys; sys.stderr.write('x' * 99 + '\\n') or None\n"
               "for _ in range(100_000): sys.stderr.write('x' * 99 + '\\n')\n"
               "print('done')")
    assert command.run(flood).output == "done"


def test_the_result_keeps_the_last_thousand_lines():
    out = command.run(py("for i in range(1500): print(i)")).output.splitlines()
    assert len(out) == 1000 and out[0] == "500" and out[-1] == "1499"


# -- the exit table ---------------------------------------------------------


class NotDelivered(Exception):
    pass


def test_exit_zero_is_success():
    result = command.run(py("print('hi')"))
    assert (result.code, result.output, result.events) == (0, "hi", 0)


def test_a_code_mapped_to_ok_is_success():
    assert command.run(py("raise SystemExit(3)"), exit_codes={3: command.OK}).code == 3


def test_a_code_mapped_to_an_exception_raises_it_with_the_output():
    with pytest.raises(NotDelivered) as info:
        command.run(py("print('telegram refused'); raise SystemExit(1)"), exit_codes={1: NotDelivered})
    assert "exited 1" in str(info.value) and "telegram refused" in str(info.value)


def test_an_unknown_code_raises_command_failed():
    with pytest.raises(command.CommandFailed) as info:
        command.run(py("import sys; print('why', file=sys.stderr); raise SystemExit(7)"))
    assert info.value.code == 7 and "why" in info.value.output
    assert isinstance(info.value, CereyanError)


def test_a_code_mapped_to_abort_is_not_retried(store, tmp_path):
    tries = tmp_path / "tries"
    bad = command.Tool(PY, "-c", f"open({str(tries)!r}, 'a').write('x'); raise SystemExit(2)",
                       exit_codes={2: Abort})

    @task(retries=3, retry_delay=0)
    def call():
        bad.run()

    @flow
    def lane():
        call()

    with pytest.raises(Abort):
        lane()
    assert tries.read_text() == "x", "a bad invocation was tried again"


def test_a_tool_binds_its_program_and_defaults():
    echo = command.Tool(PY, "-c", "import sys; print(' '.join(sys.argv[1:]))", exit_codes={})
    assert echo.run("a", "b").output == "a b"
    assert "Tool(" in repr(echo)


# -- events and marks offline -----------------------------------------------


def test_json_lines_become_events_in_an_offline_run(store):
    printer = py("import json\n"
                 "print(json.dumps({'kind': 'price_move', 'id': 'a1'}))\n"
                 "print('checked 12 markets')\n"
                 "print(json.dumps({'id': 'no kind'}))\n"
                 "print('[1, 2]')")

    @flow
    def alerts():
        return command.run(printer, events="account.{kind}")

    result = alerts()
    assert result.events == 1
    assert result.output.splitlines() == ["checked 12 markets", '{"id": "no kind"}', "[1, 2]"]
    recorded = events(store, "account.price_move")
    assert len(recorded) == 1 and recorded[0]["payload"]["id"] == "a1"


def test_a_function_names_the_events(store):
    printer = py("import json; print(json.dumps({'alert': {'kind': 'digest', 'id': 'd1'}})); print(json.dumps({'other': 1}))")

    def name(message):
        if "alert" in message:
            return f"account.{message['alert']['kind']}", message["alert"]
        return None

    @flow
    def digest():
        return command.run(printer, events=name)

    result = digest()
    assert result.events == 1 and result.output == '{"other": 1}'
    assert events(store, "account.digest")[0]["payload"]["id"] == "d1"


FOLLOWER = """
import json, sys
print(json.dumps({"alert": {"kind": "a", "n": 1}}), flush=True)
print(json.dumps({"alert": {"kind": "a", "n": 2}}), flush=True)
print(json.dumps({"mark": 2}), flush=True)
line = sys.stdin.readline().strip()
print("saved place " + line, flush=True)
"""


def test_a_mark_is_written_back_after_its_events(store):
    def name(message):
        return ("stream.alert", message["alert"]) if "alert" in message else None

    @flow
    def follow():
        return command.run(py(FOLLOWER), events=name, ack="mark")

    result = follow()
    assert result.output == "saved place 2"
    assert [e["payload"]["n"] for e in events(store, "stream.alert")] == [1, 2]


def test_ack_and_stdin_together_are_refused():
    with pytest.raises(ValueError, match="stdin and ack"):
        command.run(py("pass"), stdin="x", ack="mark")


def test_stdin_is_written_and_closed():
    assert command.run(py("import sys; print(sys.stdin.read().upper())"), stdin="hello").output == "HELLO"


# -- stopping ---------------------------------------------------------------


def test_a_command_timeout_stops_the_program(tmp_path):
    pid_file = tmp_path / "pid"
    sleeper = py(f"import os, time; open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(600)")
    with pytest.raises(command.TimedOut) as info:
        command.run(sleeper, timeout=1, grace=1)
    assert "timeout of 1 s" in str(info.value)
    from server_helpers import is_alive

    assert not is_alive(int(pid_file.read_text()))


# -- in a code rule ----------------------------------------------------------


def test_a_rule_calling_a_failing_program_fails_its_action(store, isolated_home):
    app = App("command-rules")
    notify = command.Tool(PY, "-c", "print('chat not found'); raise SystemExit(1)", exit_codes={1: NotDelivered})

    @app.rule(on="lane.alert")
    def send(event, run):
        notify.run()

    @app.flow
    def watch():
        from cereyan import emit_event

        emit_event("lane.alert", {"id": 1})

    from cereyan.rules import register_with_store

    register_with_store(store)
    watch()
    store.flush()
    import sqlite3

    db = sqlite3.connect(os.path.join(str(isolated_home), "db.sqlite"))
    outcomes = [json.loads(o) for (o,) in db.execute("SELECT outcomes FROM rule_firing")]
    db.close()
    failed = [o for row in outcomes for o in row if o["status"] == "failed"]
    assert failed and "NotDelivered" in failed[-1]["error"] and "chat not found" in failed[-1]["error"]


def test_the_events_are_flushed_before_the_mark_is_written(monkeypatch):
    order: list[str] = []

    class Backend:
        def report_ahead(self):
            order.append("flush")
            return True

        def cancel_requested(self):
            return False

    import cereyan.events
    from cereyan import command as command_module

    monkeypatch.setattr(command_module, "_backend", lambda: Backend())
    monkeypatch.setattr(cereyan.events, "emit_event", lambda name, payload: order.append(f"emit {payload['n']}"))

    def name(message):
        return ("stream.alert", message["alert"]) if "alert" in message else None

    result = command.run(py(FOLLOWER), events=name, ack="mark")
    assert order == ["emit 1", "emit 2", "flush"]
    assert result.output == "saved place 2"


def test_a_mark_is_withheld_when_its_events_are_not_stored(monkeypatch, tmp_path):
    from cereyan import command as command_module
    from cereyan.exceptions import CereyanError

    class Backend:
        def report_ahead(self):
            return False

        def cancel_requested(self):
            return False

    saved = tmp_path / "saved"
    follower = "\n".join([
        "import json, sys",
        "print(json.dumps({'mark': 1}), flush=True)",
        "line = sys.stdin.readline()",
        f"line and open({str(saved)!r}, 'w').write(line)",
    ])
    monkeypatch.setattr(command_module, "_backend", lambda: Backend())
    with pytest.raises(CereyanError, match="mark 1 could not be confirmed"):
        command.run(py(follower), events=lambda message: None, ack="mark", grace=0.5)
    assert not saved.exists()


def test_a_timed_task_that_times_out_stops_its_program(store, tmp_path):
    from server_helpers import is_alive

    pid_file = tmp_path / "pid"
    sleeper = py(f"import os, time; open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(600)")

    @task(timeout_seconds=1)
    def slow():
        command.run(sleeper, grace=0.5)

    @flow
    def lane():
        slow()

    with pytest.raises(TimeoutError):
        lane()
    program = int(pid_file.read_text())
    import time

    end = time.time() + 5
    while is_alive(program) and time.time() < end:
        time.sleep(0.05)
    assert not is_alive(program), "the task timed out and its program ran on"


@pytest.mark.skipif(sys.platform == "win32", reason="pthread_kill")
def test_an_interrupted_wait_abandons_the_task_body():
    """A cancel interrupts the caller's wait: the body learns it was given up
    on even after the run, and its cancel flag, are gone."""
    import signal
    import threading
    import time
    from types import SimpleNamespace

    from cereyan.runners import ThreadRunner, body_abandoned

    seen = threading.Event()

    def fn():
        end = time.time() + 10
        while time.time() < end:
            if body_abandoned():
                seen.set()
                return
            time.sleep(0.02)

    main = threading.main_thread().ident
    threading.Timer(0.3, lambda: signal.pthread_kill(main, signal.SIGINT)).start()
    with pytest.raises(KeyboardInterrupt):
        ThreadRunner().run_function(SimpleNamespace(fn=fn), (), {}, 30)
    assert seen.wait(2), "the body never learned it was abandoned"
    assert not body_abandoned(), "outside a task body it is never set"
