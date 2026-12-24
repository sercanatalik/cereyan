"""Scheduled workloads. Times at the API boundary are UTC microseconds."""

import time

import psutil

from runner import wait


def due_in(seconds):
    return time.time_ns() // 1000 + int(seconds * 1e6)


def state(run):
    return run["state"]["name"]


def burst(t, count, period):
    stream = t.launch("stream")
    wait(lambda: t.trace("stream"))
    names = t.config["flows"]
    due = due_in(3)
    start = time.monotonic()
    rows = []
    for i in range(count + 1):
        ids = {
            n: t.schedule(n, due, period) if not i else t.upcoming(n, due)
            for n in names
        }
        if due_in(0) >= due:
            raise RuntimeError("missed schedule setup window")
        time.sleep(max(0, (due - due_in(0)) / 1e6))
        runs = {n: t.done(uid) for n, uid in ids.items()}
        rows.append(
            {
                "due": due,
                "warmup": i == 0,
                "states": {n: state(r) for n, r in runs.items()},
                "delay_ms": {
                    n: (r["start_time"] - due) / 1000
                    for n, r in runs.items()
                    if r["start_time"]
                },
            }
        )
        due += period * 1000000
        if i % 10 == 0:
            t.save(
                "progress",
                {
                    "bursts": i,
                    "seconds": time.monotonic() - start,
                    "latest": rows[-1],
                    "samples": t.samples[-2:],
                },
            )
    (t.root / "stop").touch()
    t.done(stream)
    t.save("bursts", rows)
    return rows


def watcher(t):
    burst(t, 100 if t.full else 1, 5)


def notifications(t):
    noop = []
    for _ in range(102 if t.full else 4):
        before = time.monotonic_ns()
        t.done(t.launch("noop"))
        noop.append((t.trace("noop")[-1]["t"] - before) / 1e6)
    t.save("noop", noop[1:])
    t.done(t.launch("flood"))
    wait(lambda: len(t.trace("accepted")) >= 31, 12)
    return len(t.trace("accepted"))


def datawatch(t):
    minute = 60 if t.full else 0.2
    anchor = due_in(2)
    schedule = []
    for offset, name, deadline in [
        (0, "covariance", 900),
        (0, "signals", 900),
        (5, "compact", 1800),
        (25, "project", 1800),
        (30, "covariance", 900),
        (30, "signals", 900),
    ]:
        due = anchor + int(offset * minute * 1e6)
        schedule.append((name, due, t.schedule(name, due, deadline=deadline)))
    results = []
    for name, due, uid in schedule:
        time.sleep(max(0, (due - due_in(0)) / 1e6))
        r = t.done(uid, 340)
        results.append(
            {
                "name": name,
                "due": due,
                "state": state(r),
                "wait_ms": (r["start_time"] - due) / 1000 if r["start_time"] else None,
            }
        )
    t.save("timeline", results)
    refused = t.done(t.launch("rebuild", refuse=True))
    retry = t.launch("rebuild")
    wait(lambda: any(e["name"] == "attempt" for e in t.trace("end")))
    queued = t.launch("compact")
    readers = [t.launch(n) for n in ("watch", "retain")]
    status = [state(t.done(uid)) for uid in readers]
    rebuild = t.done(retry, 810)
    writer = t.done(queued)
    tree = t.launch("cancel_writer")
    wait(lambda: any(e["name"] == "leaf" for e in t.trace("child")))
    children = [
        psutil.Process(e["pid"])
        for e in t.trace("child")
        if e["name"] in ("tree", "leaf")
    ]
    (t.root / "handoff").write_text(" ".join(str(p.pid) for p in children))
    handoff = t.launch("compact")
    t.api(f"runs/{tree}/cancel", {})
    cancelled = t.done(tree, 60)
    successor = t.done(handoff)
    survivors = {}
    for p in children:
        try:
            if p.is_running():
                survivors[p.pid] = p.status()
                if survivors[p.pid] != psutil.STATUS_ZOMBIE:
                    p.kill()
        except psutil.NoSuchProcess:
            pass
    t.save(
        "contention",
        {
            "queued": queued,
            "refused": state(refused),
            "rebuild": state(rebuild),
            "readers": status,
            "writer": state(writer),
            "cancelled": state(cancelled),
            "successor": state(successor),
            "survivors": survivors,
        },
    )
    return results
