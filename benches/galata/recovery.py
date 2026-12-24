"""Only confirmation and fault trials route engine traffic through a local report barrier."""

import contextlib
import http.client
import http.server
import json
import threading
import time

import psutil

from runner import HOST, Trial, wait


class Barrier:
    def __init__(self, phase):
        self.phase = phase
        self.blocked = threading.Event()
        self.release = threading.Event()
        self.timeline = {}
        self.receipts = {}

    def attach(self, port, base, env):
        gate = self

        class Forward(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def forward(self):
                data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                probe = (
                    self.path == "/api/engine/report"
                    and b"probe.alert" in data
                    and not gate.release.is_set()
                )

                def hold():
                    gate.timeline["blocked"] = time.monotonic_ns()
                    gate.blocked.set()
                    gate.release.wait(15)

                if probe:
                    gate.timeline["request"] = time.monotonic_ns()
                    if gate.phase == "after_save":
                        hold()
                        # Simulate loss of the interrupted connection. Forwarding
                        # after the crash would persist a report the engine lost.
                        self.close_connection = True
                        return
                conn = http.client.HTTPConnection(HOST, port, timeout=60)
                try:
                    headers = {
                        k: v
                        for k, v in self.headers.items()
                        if k.lower() in ("content-type", "authorization")
                    }
                    conn.request(self.command, self.path, data, headers)
                    response = conn.getresponse()
                    body = response.read()
                    if (
                        self.path == "/api/engine/report"
                        and b"bench.confirm" in data
                        and response.status < 300
                    ):
                        timestamp = time.monotonic_ns()
                        through = json.loads(body)["last_seq"]
                        for event in json.loads(data)["events"]:
                            if (
                                event.get("name") == "bench.confirm"
                                and event["seq"] <= through
                            ):
                                gate.receipts.setdefault(
                                    event["payload"]["id"], timestamp
                                )
                    if probe and response.status < 300:
                        gate.timeline["response"] = time.monotonic_ns()
                        if gate.phase != "after_save":
                            hold()
                    with contextlib.suppress(OSError):
                        self.send_response(response.status)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                finally:
                    conn.close()

            do_GET = do_POST = forward

        self.http = http.server.ThreadingHTTPServer((HOST, 0), Forward)
        env["CEREYAN_SERVER"] = f"http://{HOST}:{self.http.server_port}"
        threading.Thread(target=self.http.serve_forever, daemon=True).start()

    def close(self):
        self.release.set()
        self.http.shutdown()
        self.http.server_close()


def reconcile(saved, events, accepted):
    return {
        "missing": sorted(set(saved) - set(events)),
        "replays": len(events) - len(set(events)),
        "duplicate_acceptances": len(accepted) - len(set(accepted)),
    }


def probe(out, version, phase):
    gate = Barrier(phase)
    try:
        with Trial(out / phase, version, "watcher", proxy=gate).serve() as t:
            if phase != "before_ack":
                (t.root / "permit").touch()
            t.launch("recovery")
            wait(lambda: t.trace("marker"))
            evidence = {"phase": phase, "boundary": False, "timeline": gate.timeline}
            try:
                if not gate.blocked.wait(4):
                    return evidence
                if phase != "before_ack" and not (t.root / "saved").exists():
                    return evidence
                engine = psutil.Process(t.trace("engine")[0]["pid"])
                if engine not in t.process.children():
                    raise RuntimeError("unexpected engine identity")
                engine.kill()
                wait(lambda: not engine.is_running())
                gate.timeline["killed"] = time.monotonic_ns()
                saved = ["alert-1"] if (t.root / "saved").exists() else []
                gate.release.set()
                (t.root / "permit").touch()
                (t.root / "finish").touch()
                replay = t.done(t.launch("recovery"))
                events = t.api("events?name=probe.alert&limit=100")["items"]
                ids = [e["payload"]["id"] for e in events]
                if ids:
                    wait(lambda: len(t.trace("accepted")) >= len(ids))
                accepted = [e["uid"] for e in t.trace("accepted")]
                evidence.update(
                    boundary=replay["state"]["name"] == "Completed",
                    saved=saved,
                    events=ids,
                    accepted=accepted,
                    attempts=len(t.trace("marker")),
                    **reconcile(saved, ids, accepted),
                )
                return evidence
            finally:
                t.save("recovery", evidence)
    finally:
        gate.close()


def confirmations(out, version, mode):
    gate = Barrier("healthy")
    count = 101 if mode == "full" else 4
    try:
        with Trial(out / "confirmation", version, "watcher", mode, gate).serve() as t:
            t.done(t.launch("confirmation", count=count), 45)
            sent = t.trace("sent")
            rows = [
                {
                    "uid": e["uid"],
                    "sent": e["t"],
                    "response": gate.receipts.get(e["uid"]),
                }
                for e in sent
            ]
            t.save("receipts", rows)
    finally:
        gate.close()
