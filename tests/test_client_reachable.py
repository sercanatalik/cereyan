"""A server that answers 503 while it cannot start engines is still reachable:
CLI commands must work against it, since that is when an operator needs them."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from cereyan.client import Client


def serve(status: int, body: bytes):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - http.server API
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd


@pytest.mark.parametrize(
    ("status", "body", "healthy", "reachable"),
    [
        (200, {"ok": True}, True, True),
        # Another service now on the port a stale server.json names.
        (200, {"status": "up"}, False, False),
        (503, {"ok": False, "reason": "engine_spawn_failing", "consecutive_failures": 3}, False, True),
        # A 503 from something that is not a cereyan server (a proxy page) is not ours.
        (503, {"error": "upstream unavailable"}, False, False),
        (404, {"error": "not found"}, False, False),
    ],
)
def test_reachable_versus_healthy(status, body, healthy, reachable):
    httpd = serve(status, json.dumps(body).encode())
    try:
        client = Client(f"http://127.0.0.1:{httpd.server_address[1]}")
        assert client.health() is healthy
        assert client.reachable() is reachable
    finally:
        httpd.shutdown()


def test_nothing_listening_is_unreachable():
    httpd = serve(200, b"{}")
    port = httpd.server_address[1]
    httpd.shutdown()
    httpd.server_close()
    assert Client(f"http://127.0.0.1:{port}").reachable() is False
