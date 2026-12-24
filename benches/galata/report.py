"""Compute verdicts from retained evidence without importing the tested release."""

import json
import math
from collections import defaultdict


def stats(xs):
    ordered = sorted(xs)
    result = {"n": len(xs), "max": max(xs, default=None)}
    for p, minimum in [(50, 1), (95, 20), (99, 100)]:
        result[f"p{p}"] = (
            ordered[math.ceil(len(xs) * p / 100) - 1] if len(xs) >= minimum else None
        )
    return result


def peak(intervals):
    busy = maximum = 0
    for _, delta in sorted((t, d) for a, b in intervals for t, d in ((a, 1), (b, -1))):
        busy += delta
        maximum = max(maximum, busy)
    return maximum


def clock_jump(samples):
    offsets = [s["utc"] - s["t"] for s in samples if "utc" in s]
    return not offsets or max(offsets) - min(offsets) > 50_000_000


def delta(a, b):
    if a is None or b is None:
        return "inconclusive (insufficient samples)"
    pct = f"{100 * (b - a) / a:+.2f}%" if a else "zero baseline"
    return f"{b - a:+.3f} ({pct})"


def verdict(failures, gaps):
    return "FAIL" if failures else "INCONCLUSIVE" if gaps else "PASS"


def read(p):
    return json.loads(p.read_text())


def check_writers(intervals, survivors):
    problems = []
    if peak(intervals) > 1:
        problems.append("overlapping writers")
    if survivors:
        problems.append(f"descendants at writer handoff {survivors}")
    return problems


def analyse(path):
    failures, gaps = [], []
    values = defaultdict(list)
    detail = {}
    for file in sorted(path.glob("*/observations.json")):
        folder = file.parent
        key = folder.name
        data = read(file)
        trace = data["trace"]
        if data["cleanup_survivors"]:
            failures.append(key + " surviving server children")
        if (folder / "recovery.json").exists():
            probe = read(folder / "recovery.json")
            detail[key] = probe
            if not probe["boundary"]:
                gaps.append(key + " boundary unobserved")
            if probe.get("missing"):
                failures.append(f"{key} missing acknowledged {probe['missing']}")
            continue
        samples = [s for s in data["samples"] if "rss" in s]
        if len(samples) != len(data["samples"]) or clock_jump(samples):
            gaps.append(key + " telemetry gap or clock jump")
        if samples:
            values[key + ".rss_MiB"] = [s["rss"] / 2**20 for s in samples]
            detail[key + ".engines_seen"] = len(
                {i for s in samples for i in s["engines"]}
            )
            detail[key + ".peak_processes"] = max(s["processes"] for s in samples)
            detail[key + ".peak_live_cpu_seconds"] = max(
                s["cpu_seconds"] for s in samples
            )
        if (folder / "receipts.json").exists():
            rows = read(folder / "receipts.json")
            if not rows or any(e["response"] is None for e in rows):
                gaps.append("missing report confirmations")
            values["confirmation_ms"] = [
                (e["response"] - e["sent"]) / 1e6
                for e in rows[1:]
                if e["response"] is not None
            ]
        starts = {}
        for e in trace:
            if e["kind"] == "child":
                starts[e["pid"]] = e
            if e["kind"] == "end":
                start = starts.pop(e["pid"])
                values[key + "." + e["name"] + ".child_ms"].append(
                    (e["t"] - start["t"]) / 1e6
                )
        if (folder / "bursts.json").exists():
            bursts = read(folder / "bursts.json")
            for row in bursts:
                if (
                    len(row["states"]) != 11
                    or row["states"].get("stream") != "Skipped"
                    or any(
                        v != "Completed"
                        for n, v in row["states"].items()
                        if n != "stream"
                    )
                ):
                    failures.append(f"unexpected burst outcomes at {row['due']}")
                if not row["warmup"]:
                    for n, x in row["delay_ms"].items():
                        values[n + ".start_ms"].append(x)
            if sum(e["kind"] == "stream" for e in trace) != 1:
                failures.append("stream count")
            stream = read(folder / "flows.json")["stream"]
            occupied = peak(
                [
                    (r["start_time"], r["end_time"])
                    for r in data["runs"]
                    if r["flow_id"] != stream and r["start_time"] and r["end_time"]
                ]
            )
            detail["peak_processors"] = occupied
            if occupied > 4:
                failures.append("processor limit exceeded")
            warm = [s for s in samples if s["utc"] > bursts[1]["due"] * 1000]
            if len(warm) > 1:
                hours = (warm[-1]["t"] - warm[0]["t"]) / 3.6e12
                detail["rss_change_MiB"] = (warm[-1]["rss"] - warm[0]["rss"]) / 2**20
                detail["observed_hours"] = hours
                detail["rss_MiB_per_hour"] = detail["rss_change_MiB"] / hours
        if (folder / "noop.json").exists():
            values["noop.request_to_entry_ms"] = read(folder / "noop.json")
            times = {
                kind: {e["uid"]: e["t"] for e in trace if e["kind"] == kind}
                for kind in ("emit", "dispatch", "accepted")
            }
            detail["suppressed"] = sorted(
                set(times["emit"]) - set(times["dispatch"]), key=str
            )
            if len(detail["suppressed"]) != 1 or "health" not in times["accepted"]:
                gaps.append("notification count")
            for uid, end in times["accepted"].items():
                k = "health" if uid == "health" else "account"
                values[k + ".emit_to_dispatch_ms"].append(
                    (times["dispatch"][uid] - times["emit"][uid]) / 1e6
                )
                values[k + ".action_ms"].append((end - times["dispatch"][uid]) / 1e6)
        if (folder / "timeline.json").exists():
            timeline = read(folder / "timeline.json")
            detail["timeline"] = timeline
            for item in timeline:
                if item["wait_ms"] is not None:
                    values[item["name"] + ".due_to_start_ms"].append(item["wait_ms"])
            if any(item["state"] != "Completed" for item in timeline):
                gaps.append("incomplete writer timeline")
            ids = read(folder / "flows.json")
            writers = {ids[n] for n in [*data["config"]["writers"], "cancel_writer"]}
            spans = []
            for r in data["runs"]:
                if r["flow_id"] in writers and r["start_time"] and r["end_time"]:
                    spans.append((r["start_time"], r["end_time"]))
                    name = next(n for n, i in ids.items() if i == r["flow_id"])
                    values[name + ".hold_ms"].append(
                        (r["end_time"] - r["start_time"]) / 1000
                    )
            detail["deadline_misses"] = sum(
                r["state"]["details"].get("reason") == "missed_start_deadline"
                for r in data["runs"]
            )
            commands = [
                e["name"]
                for e in trace
                if e["kind"] == "child" and e["name"] in data["config"]["signals"]
            ]
            projection = next(
                (r for r in data["runs"] if r["flow_id"] == ids["project"]), None
            )
            if (
                not projection
                or not projection["end_time"]
                or projection["end_time"] <= timeline[-1]["due"]
            ):
                gaps.append("projection did not cross :45")
            if commands != data["config"]["signals"] * 2:
                failures.append("unexpected calculator sequence")
            c = detail["contention"] = read(folder / "contention.json")
            survivors = [e["kind"] for e in trace if e["kind"].startswith("survivor-")]
            failures.extend(check_writers(spans, survivors or c["survivors"]))
            if (
                c["readers"] != ["Completed"] * 2
                or c["writer"] != "Completed"
                or c["rebuild"] != "Completed"
                or c["refused"] != "Failed"
                or c["cancelled"] != "Cancelled"
                or c["successor"] != "Completed"
            ):
                failures.append("unexpected contention outcomes")
            if sum(e["kind"] == "refuse" for e in trace) != 1:
                failures.append("refusal retried")
            ends = [
                e["t"] for e in trace if e["kind"] == "end" and e["name"] == "attempt"
            ]
            attempts = [e["t"] for e in trace if e["kind"] == "attempt"]
            if len(attempts) != 4:
                failures.append("unexpected retry count")
            waits = []
            for a, b in zip(ends, attempts[1:]):
                pts = [s for s in samples if a <= s["t"] < b and "busy" in s]
                if not pts:
                    gaps.append("missing retry telemetry")
                waits.append(
                    {
                        "seconds": (b - a) / 1e9,
                        "samples": len(pts),
                        "busy_samples": sum(s["busy"] > 0 for s in pts),
                        "blocked_samples": sum(
                            str(c["queued"]) in s["blocked"] for s in pts
                        ),
                    }
                )
            detail["retry_waits"] = waits
            if len(waits) != 3 or any(
                w["seconds"] + 0.01 < delay
                for w, delay in zip(waits, data["config"]["delays"])
            ):
                failures.append("retry delay shorter than configured")
    if not detail:
        gaps.append("no workload evidence")
    detail["advisory"] = {}
    for metric, p, limit in [
        ("watch.start_ms", "p99", 100),
        ("limits.start_ms", "p99", 100),
        ("noop.request_to_entry_ms", "p95", 5),
        ("confirmation_ms", "p99", 50),
    ]:
        actual = stats(values.get(metric, []))[p]
        detail["advisory"][metric] = {
            "target_ms": limit,
            "percentile": p,
            "actual_ms": actual,
            "below_target": actual < limit if actual is not None else None,
        }
    result = {
        "safety": verdict(failures, gaps),
        "failures": failures,
        "gaps": gaps,
        "detail": detail,
        "metrics": {k: stats(v) for k, v in values.items()},
    }
    (path / "results.json").write_text(json.dumps(result, indent=2))
    return result


def compare(root, paths):
    trials = [(read(p / "manifest.json"), read(p / "results.json")) for p in paths]
    lines = [
        "# Galata benchmark",
        "",
        "Latency targets are advisory. A dash means insufficient samples.",
        "",
    ]
    for m, r in trials:
        lines.extend(
            [
                f"## {m['version']} ({m['mode']})",
                "",
                f"Safety **{r['safety']}**",
                "",
                *["- " + x for x in r["failures"] + r["gaps"]],
                "",
            ]
        )
        for name in (
            "peak_processors",
            "suppressed",
            "watcher.peak_processes",
            "watcher.engines_seen",
            "rss_change_MiB",
            "observed_hours",
        ):
            if name in r["detail"]:
                lines.append(f"- {name} = {r['detail'][name]}")
        for index, delay in enumerate(r["detail"].get("retry_waits", []), 1):
            lines.append(
                f"- Retry {index} waited {delay['seconds']:.3f} s. The queued writer was blocked in {delay['blocked_samples']}/{delay['samples']} samples."
            )
        for metric, target in r["detail"]["advisory"].items():
            if target["actual_ms"] is not None:
                status = "met" if target["below_target"] else "missed"
                lines.append(
                    f"- {metric} {target['percentile']} {status} the {target['target_ms']} ms target"
                )
        lines.append("")
    if len(trials) == 2:
        (m, a), (n, b) = sorted(trials, key=lambda x: x[0]["version"])
        lines.extend(
            [f"A is {m['version']}. B is {n['version']}. Change uses the median.", ""]
        )
        if (
            m["conditions"] != n["conditions"]
            or m["mode"] != n["mode"]
            or a["gaps"]
            or b["gaps"]
        ):
            lines.append(
                "Comparison inconclusive due to unmatched conditions or incomplete evidence."
            )
        else:
            lines.extend(
                [
                    "| Metric | Samples A/B | A p50 | B p50 | Change | A p95 | B p95 | A p99 | B p99 |",
                    "|---|---|---|---|---|---|---|---|---|",
                ]
            )
            for k in sorted(a["metrics"].keys() | b["metrics"].keys()):
                x, y = a["metrics"].get(k, stats([])), b["metrics"].get(k, stats([]))
                cells = [
                    k,
                    f"{x['n']}/{y['n']}",
                    x["p50"],
                    y["p50"],
                    delta(x["p50"], y["p50"]),
                    x["p95"],
                    y["p95"],
                    x["p99"],
                    y["p99"],
                ]
                lines.append(
                    "| "
                    + " | ".join(
                        "-"
                        if z is None
                        else f"{z:.3f}"
                        if isinstance(z, float)
                        else str(z)
                        for z in cells
                    )
                    + " |"
                )
    if any(m["mode"] != "full" for m, _ in trials):
        lines.append("\nThis run does not qualify as a full release comparison.")
    (root / "summary.md").write_text("\n".join(lines) + "\n")
