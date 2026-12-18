# SPDX-License-Identifier: MIT
import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import uuid

import activity


class SourceTest(unittest.TestCase):
    @patch("sys.platform", "linux")
    def test_cpu_and_pressure(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "pressure").mkdir()
            pressure = proc / "pressure/cpu"
            (proc / "stat").write_text("cpu 1 2 3 4 5 6 7 8 9 10\ncpu0 1 2 3 4 5 6 7 8\n")
            self.assertIsNone(activity.cpu_sample(proc)["someUs"])
            pressure.write_text("some avg10=1.2 total=50000\nfull avg10=0.0 total=0\n")
            a = activity.cpu_sample(proc)
            self.assertEqual(len(a["ticks"]), 8)
            # 70 busy ticks, 15 idle, 10 I/O wait, 5 stolen. Exclude guest ticks.
            (proc / "stat").write_text("cpu 41 3 22 19 15 10 13 13 49 22\n")
            pressure.write_text("some avg10=0.1 total=175000\n")
            b = activity.cpu_sample(proc)
            self.assertEqual(activity.cpu_rates(a, b, 500_000_000),
                             dict(busyPct=70, ioWaitPct=10, stealPct=5, pressurePct=25))
            self.assertIsNone(activity.cpu_rates(a, dict(b, someUs=None), 500_000_000)["pressurePct"])
            self.assertIsNone(activity.cpu_rates(a, b, 1)["pressurePct"])
            self.assertEqual(activity.cpu_rates(a, b, 124_999_000, 1100)["pressurePct"], 100)
            self.assertIsNone(activity.cpu_rates(a, b, 124_999_000, 900)["pressurePct"])
            self.assertIsNone(activity.cpu_rates(a, a, 1)["busyPct"])
            self.assertTrue(all(v is None for v in activity.cpu_rates(b, a, 500_000_000).values()))

    @patch("sys.platform", "darwin")
    def test_no_linux_metrics(self):
        self.assertIsNone(activity.cpu_sample())
        self.assertTrue(all(v is None for v in activity.cpu_rates(None, None, 1).values()))


class ActivityTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "load-activity.jsonl"
        identity = dict(jobId=str(uuid.uuid4()), planHash="a"*64, target="pg18", runId="run")
        self.rec = dict(identity, platform="Linux-test")
        self.stage = dict(stage="load", startNs=1, endNs=500_000_100)
        cpu = dict(ticks=dict.fromkeys(activity.TICKS, 0), someUs=1)
        vacuum = dict(table="edges", automatic=False, phase="scanning heap",
                      scanned=13, vacuumed=0, total=20, wait=None)
        self.pg = dict(databaseOid=5, timed=1, requested=1, done=1, buffersWritten=42,
                       checkpointerWait="CheckpointWriteDelay", walInsertBytes=500,
                       walFpi=50, walBytes=1024, vacuumLockWaiters=1,
                       vacuum=[vacuum, dict(vacuum, table="nodes", automatic=True)])
        self.rows = [
            dict(identity, kind="start", stage="load", sampleNs=2, tickNs=100, readEndNs=101, cpu=cpu, logicalCPUs=8,
                 intervalNs=activity.INTERVAL_NS),
            dict(kind="sample", sampleNs=10, tickNs=108, readEndNs=109, cpu=cpu, pg=self.pg, requestTickNs=103),
            dict(kind="end", sampleNs=500_000_002, tickNs=500_000_100, readEndNs=500_000_101, samples=1,
                 cpu=dict(ticks=dict(cpu["ticks"], system=10, idle=40), someUs=250001))]

    def summarize(self, rows):
        self.path.write_text("".join(json.dumps(x) + "\n" for x in rows))
        return activity.summarize(self.path, self.rec, self.stage, 5)

    def test_time_binding_and_counts(self):
        result = self.summarize(self.rows)
        for key in ("samples", "vacuumSamples", "autovacuumSamples", "vacuumLockSamples"):
            self.assertEqual(result[key], 1)
        self.assertEqual(result["sourceCPU"]["busyPct"], 20)
        self.assertEqual(result["sourceCPU"]["pressurePct"], 50)
        for i, changes in [(0, dict(stage="verify")), (0, dict(jobId="wrong")), (0, dict(cpu=None)),
                           (1, dict(tickNs=80)), (1, dict(requestTickNs=40)), (1, dict(sampleNs=0)),
                           (2, dict(samples=0)), (2, dict(sampleNs=self.stage["endNs"]+1))]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                rows = copy.deepcopy(self.rows)
                rows[i].update(changes)
                self.summarize(rows)
        for bad in [[], self.rows[:-1], self.rows + self.rows, [self.rows[0], dict(self.rows[-1], samples=0)]]:
            with self.assertRaises(ValueError):
                self.summarize(bad)

    def test_invalid_metrics(self):
        for bad in [dict(walFpi=-1), dict(requested=-1), dict(databaseOid=4), dict(done=True),
                    dict(vacuum=[dict(self.pg["vacuum"][0], scanned=99)])]:
            with self.subTest(bad=bad), patch.dict(self.pg, bad), self.assertRaises(ValueError):
                self.summarize(self.rows)
        with patch.dict(self.rows[0]["cpu"]["ticks"], user=-1), self.assertRaises(ValueError):
            self.summarize(self.rows)

    def test_probe_does_not_wait_for_outage(self):
        # One in-flight query, a partial line and a final sample before fault injection.
        raw = json.dumps(self.pg).encode("ascii") + b"\n"
        conn = Mock()
        conn.stdout.read.side_effect = [None, raw[:20], raw[20:]]
        output = io.StringIO()
        r = activity.Recorder(output, conn, self.rec, "F3")
        r.start()
        r.poll()
        r.poll()
        r.poll()
        self.assertEqual(r.count, 1)
        r.finish()
        r.poll()
        r.finish()
        conn.terminate.assert_called_once()
        self.assertEqual([json.loads(s)["kind"] for s in output.getvalue().splitlines()],
                         ["start", "sample", "end"])
        self.assertNotIn("SELECT", output.getvalue())

    def test_unexpected_disconnect(self):
        conn = Mock()
        conn.stdout.read.return_value = b""
        r = activity.Recorder(io.StringIO(), conn, self.rec, "load")
        r.start()
        with self.assertRaisesRegex(ValueError, "disconnected"):
            r.poll()
