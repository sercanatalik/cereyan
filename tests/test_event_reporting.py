"""A custom event leaves the engine at once, without hammering a server that is down,
and with ``wait=True`` is stored before the flow goes on."""

from __future__ import annotations

import json
import statistics
import textwrap
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from cereyan import _core
from cereyan.engine.backends import ReporterBackend
from cereyan.exceptions import CereyanError
from server_helpers import ServerProcess


class FakeServer:
    """Records when each report arrives; answers 500 while `down`, 409 once the
    run is `taken` by another engine, and names the events it `refuses`."""

    def __init__(self) -> None:
        self.down = False
        self.taken = False
        self.refuses: set[int] = set()
        self.hold: threading.Event | None = None
        self.reports = 0
        self.arrived: dict[int, float] = {}
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:
                pass

            def do_POST(self) -> None:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                answer: dict = {}
                if self.path == "/api/engine/report":
                    fake.reports += 1
                    if fake.hold is not None:
                        fake.hold.wait(10)
                    if fake.taken:
                        answer = {"stale_lease": True}
                    elif not fake.down:
                        now = time.monotonic()
                        for event in body["events"]:
                            fake.arrived.setdefault(event["payload"]["id"], now)
                        seqs = [event["seq"] for event in body["events"]]
                        answer = {"last_seq": seqs[-1], "rejected": sorted(fake.refuses & set(seqs))}
                data = json.dumps(answer).encode()
                self.send_response(500 if fake.down else 409 if fake.taken else 200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.http.server_port}"
        threading.Thread(target=self.http.serve_forever, daemon=True).start()


@pytest.fixture
def reporting():
    server = FakeServer()
    client = _core.Client(server.url, "engine-test")
    client.begin_run(1)
    try:
        yield server, client
    finally:
        client.close()
        server.http.shutdown()
        server.http.server_close()


def _emit(client, i: int) -> float:
    at = time.monotonic()
    client.emit_event(1, "test.ping", json.dumps({"id": i}))
    return at


def test_an_event_is_sent_without_waiting_for_the_interval(reporting):
    server, client = reporting
    medians = []
    # On the 100 ms interval alone the median is about 50 ms in every round; a
    # busy machine only slows some of them.
    for first in (0, 15, 30):
        sent = {}
        for i in range(first, first + 15):
            sent[i] = _emit(client, i)
            time.sleep(0.13)
        client.flush(1)
        medians.append(statistics.median(server.arrived[i] - at for i, at in sent.items()))
        if medians[-1] < 0.02:
            return
    pytest.fail(f"median delay of each round, in seconds: {medians}")


def test_events_in_a_tight_loop_are_batched(reporting):
    server, client = reporting
    for i in range(5000):
        _emit(client, i)
    client.flush(1)
    assert len(server.arrived) == 5000
    assert server.reports < 500


def test_emitting_does_not_cut_short_the_backoff_from_a_failing_server(reporting):
    server, client = reporting
    server.down = True
    until = time.monotonic() + 1.5
    i = 0
    while time.monotonic() < until:
        _emit(client, i)
        i += 1
        time.sleep(0.005)
    assert 1 <= server.reports <= 6
    server.down = False
    client.flush(1)
    assert len(server.arrived) == i


def _wait(client, i: int, name: str = "test.ping") -> None:
    ReporterBackend(client, 1).emit_event(name, json.dumps({"id": i}), None, None, wait=True)


def test_a_waited_event_returns_only_once_the_server_has_it(reporting):
    server, client = reporting
    server.hold = threading.Event()
    returned = threading.Event()
    thread = threading.Thread(target=lambda: (_wait(client, 0), returned.set()), daemon=True)
    thread.start()
    assert not returned.wait(0.3)
    server.hold.set()
    assert returned.wait(5)
    assert 0 in server.arrived


def test_a_waited_event_is_not_confirmed_when_another_engine_has_the_run(reporting):
    server, client = reporting
    server.taken = True
    with pytest.raises(CereyanError, match="no longer takes reports"):
        _wait(client, 0)
    assert ReporterBackend(client, 1).report_ahead() is False


def test_a_waited_event_the_store_refuses_is_not_confirmed(reporting):
    server, client = reporting
    _wait(client, 0)
    server.refuses = {2}
    with pytest.raises(CereyanError, match="refused"):
        _wait(client, 1)
    _wait(client, 2)


def test_report_ahead_with_nothing_reported_is_true(reporting):
    _, client = reporting
    client.begin_run(2, 7)
    assert ReporterBackend(client, 2, 7).report_ahead() is True


def test_a_waited_event_outlives_an_engine_that_dies_after_it(isolated_home, write_module):
    from cereyan import engine

    module = textwrap.dedent("""
        import os
        from cereyan import App, emit_event
        app = App("dying")

        @app.flow
        def dies():
            emit_event("stream.alert", {"id": 1}, wait=True)
            os._exit(9)
    """)
    engine.close_store()
    srv = ServerProcess(str(isolated_home), str(write_module("dying", module).parent))
    try:
        flow_id = next(f["id"] for f in srv.client.flows() if f["name"] == "dies")
        srv.client._request("POST", f"/api/flows/{flow_id}/runs", body={"parameters": {}})
        until = time.time() + 20
        items = []
        while time.time() < until and not items:
            items = srv.client._request("GET", "/api/events?name=stream.alert&limit=10")["items"]
            time.sleep(0.05)
        assert [e["payload"]["id"] for e in items] == [1]
    finally:
        srv.stop()
