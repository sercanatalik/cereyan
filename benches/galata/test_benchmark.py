"""Local detector tests. Integration checks use only disposable stores."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import psutil

import profiles
from recovery import reconcile
from report import (
    analyse,
    check_writers,
    clock_jump,
    compare,
    delta,
    peak,
    stats,
    verdict,
)
from runner import HOST, Trial, fresh, wait


class Evidence(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)

    def test_drift(self):
        profiles.verify()
        p = self.path / "lane"
        (p / "flows").mkdir(parents=True)
        (p / "cereyan.toml").write_text("[server]\nmax_engines=99")
        with (
            patch.object(profiles, "ROOT", self.path),
            patch.object(profiles, "LANES", {"watcher": "lane"}),
            self.assertRaisesRegex(ValueError, "drift"),
        ):
            profiles.verify()

    def test_isolation(self):
        with self.assertRaises(ValueError):
            fresh(self.path, HOST)
        with self.assertRaises(ValueError):
            fresh(self.path / "new", "example.org")
        self.assertFalse((self.path / "new").exists())

    def test_percentiles(self):
        self.assertEqual(stats(range(100))["p99"], 98)
        self.assertIsNone(stats(range(99))["p99"])
        self.assertEqual(stats(range(20))["p95"], 18)
        self.assertIsNone(stats(range(19))["p95"])
        self.assertIsNone(stats([])["max"])
        self.assertIn("zero baseline", delta(0, 1))
        self.assertIn("inconclusive", delta(None, 1))

    def test_boundaries(self):
        self.assertEqual(peak([(1, 4), (4, 6)]), 1)
        self.assertEqual(len(check_writers([(1, 5), (4, 6)], [23])), 2)
        self.assertEqual(check_writers([(1, 4), (4, 6)], []), [])
        self.assertEqual(verdict([], ["unknown"]), "INCONCLUSIVE")

    def test_recovery(self):
        self.assertEqual(
            reconcile(["A", "B"], ["A", "A"], ["A", "A"]),
            {"missing": ["B"], "replays": 1, "duplicate_acceptances": 1},
        )
        self.assertEqual(
            reconcile(["A"], ["A", "A"], ["A"])["duplicate_acceptances"], 0
        )

    def test_clock(self):
        self.assertTrue(clock_jump([]))
        self.assertFalse(clock_jump([{"t": 1, "utc": 3}, {"t": 3, "utc": 5}]))
        self.assertTrue(clock_jump([{"t": 1, "utc": 3}, {"t": 3, "utc": 100000000}]))

    def test_unsafe_speedup(self):
        paths = []
        for version, delay in [("3", 100), ("4", 20)]:
            path = self.path / version
            paths.append(path)
            p = path / "watcher"
            p.mkdir(parents=True)
            (path / "manifest.json").write_text(
                json.dumps({"version": version, "mode": "smoke", "conditions": 1})
            )
            (p / "flows.json").write_text('{"stream":1}')
            (p / "observations.json").write_text(
                json.dumps(
                    {
                        "samples": [
                            {
                                "rss": 100,
                                "engines": [],
                                "processes": 1,
                                "cpu_seconds": 1,
                                "utc": 1,
                                "t": 1,
                            }
                        ],
                        "trace": [
                            {"kind": "stream"},
                            {"kind": "child", "pid": 5, "name": "watch", "t": 10},
                            {"kind": "end", "name": "watch", "pid": 5, "t": 3000010},
                        ],
                        "runs": [],
                        "cleanup_survivors": [],
                    }
                )
            )
            states = {str(i): "Completed" for i in range(10)}
            states["stream"] = "Skipped"
            (p / "bursts.json").write_text(
                json.dumps(
                    [
                        {
                            "warmup": i == 0,
                            "due": i,
                            "states": states,
                            "delay_ms": {"watch": 999 if i == 0 else delay},
                        }
                        for i in range(2)
                    ]
                )
            )
            if version == "4":
                p = path / "fault"
                p.mkdir()
                (p / "observations.json").write_text(
                    '{"trace":[],"cleanup_survivors":[]}'
                )
                (p / "recovery.json").write_text('{"boundary":true,"missing":["X"]}')
            r = analyse(path)
            self.assertEqual(r["metrics"]["watch.start_ms"]["p50"], delay)
            self.assertEqual(r["metrics"]["watcher.watch.child_ms"]["p50"], 3)
            self.assertEqual(r["safety"], "FAIL" if version == "4" else "PASS")
        compare(self.path, paths)
        report = self.path / "summary.md"
        for phrase in ("FAIL", "-80.00%", "does not qualify"):
            self.assertIn(phrase, report.read_text())
        manifest = paths[1] / "manifest.json"
        manifest.write_text(
            json.dumps({**json.loads(manifest.read_text()), "conditions": 2})
        )
        compare(self.path, paths)
        self.assertIn("inconclusive", report.read_text())

    def test_full_delays(self):
        t = Trial(self.path / "trial", "4.1.0", "datawatch", "full")
        self.assertEqual(sum(t.config["delays"]), 750)
        self.assertEqual(len(t.config["signals"]), 11)

    def test_interruption(self):
        with (
            patch.dict(os.environ, {"TEST_SECRET": "never-forward"}),
            self.assertRaises(KeyboardInterrupt),
            Trial(self.path / "trial", "4.1.0", "watcher").serve() as t,
        ):
            t.launch("stream")
            wait(lambda: t.trace("stream"))
            self.assertNotIn("TEST_SECRET", t.process.environ())
            children = t.process.children(recursive=True)
            raise KeyboardInterrupt
        self.assertFalse(t.root.exists())
        self.assertFalse(t.process.is_running())
        self.assertFalse(
            [
                p
                for p in children
                if p.is_running() and p.status() != psutil.STATUS_ZOMBIE
            ]
        )
