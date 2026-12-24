"""A custom event leaves the engine at once, without hammering a server that is down."""

from __future__ import annotations

import json
import statistics
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from cereyan import _core


class FakeServer:
    """Records when each report arrives; answers 500 while `down`."""

    def __init__(self) -> None:
        self.down = False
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
                    if not fake.down:
                        now = time.monotonic()
                        for event in body["events"]:
                            fake.arrived.setdefault(event["payload"]["id"], now)
                        answer = {"last_seq": body["events"][-1]["seq"]}
                data = json.dumps(answer).encode()
                self.send_response(500 if fake.down else 200)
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
    sent = {}
    for i in range(15):
        sent[i] = _emit(client, i)
        time.sleep(0.13)
    client.flush(1)
    delays = [server.arrived[i] - at for i, at in sent.items()]
    # On the 100 ms interval alone the median is about 50 ms.
    assert statistics.median(delays) < 0.02, delays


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
