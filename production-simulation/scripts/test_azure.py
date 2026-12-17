# SPDX-License-Identifier: MIT
from pathlib import Path
import tempfile
import unittest

import azure_metrics


class MetricsTest(unittest.TestCase):
    def test_raw_samples(self):
        a = dict(bootId="a", device="8:16", tickNs=1, readOps=2, writeOps=3)
        b = dict(a, tickNs=1000000001, readOps=5, writeOps=4)
        stage = dict(stage="load", diskStart=a, diskEnd=b, durationNs=1000000000,
                     peakRSSBytes=2048, peakTempBytes=50)
        rec = dict(runId="run", jobId="job", source="cosmos", target="pg18",
                   startNs=1, endNs=1000000001, stages=[stage])
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            log = d / "charges.txt"
            for raw in ("", "NaN\n", "-1\n", "1.2", "0\n"):
                log.write_text(raw)
                with self.assertRaises(ValueError):
                    azure_metrics.summarize(rec, d)
            log.write_text("1.2\n2.3\n")
            result = azure_metrics.summarize(rec, d)
            self.assertEqual(result["diskIOPS"], 4)
            self.assertEqual(result["requestUnits"], 3.5)
            self.assertEqual(result["chargedResponses"], 2)
            for bad in (dict(b, bootId="b"), dict(b, device="sdb"), dict(b, tickNs=0), dict(b, writeOps=1)):
                with self.assertRaises(ValueError):
                    azure_metrics.summarize(dict(rec, stages=[dict(stage, diskEnd=bad)]), d)
