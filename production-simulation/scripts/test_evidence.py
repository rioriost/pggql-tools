# SPDX-License-Identifier: MIT
import copy
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import evidence as ev
import ownership


class EvidenceTest(unittest.TestCase):
    def test_matrix(self):
        self.assertEqual([len(set(ev.matrix(w))) for w in ev.SCALES], [9, 42, 28, 28, 28])
        self.assertEqual(sum("-fault-" in x for w in list(ev.SCALES)[1:] for x in ev.matrix(w)), 56)
        self.assertEqual(sum("+" in x for x in ev.matrix("wave4")), 14)
        for scale in ev.ROOTS.values():
            self.assertNotEqual(scale["range"], scale["gremlin"])

    def test_one_invalid_receipt_cannot_pass(self):
        with tempfile.TemporaryDirectory() as d:
            name = next(ev.matrix("wave4"))
            ev.save(Path(d) / (name + "-receipt.json"),
                    dict(status="PASS", targetNodes=0, targetEdges=0, actualRoot="0"*64))
            with self.assertRaisesRegex(ValueError, "matrix missing"):
                ev.collect(Path(d), "wave4", "trial")

    def test_reject_stale_reboot_and_missing_driver(self):
        import route
        with tempfile.TemporaryDirectory() as tmp, patch("route.boot", return_value="boot"):
            d = Path(tmp)
            ev.save(d / "pending.json", {"receipt": {"jobId": "job"}, "proof": {"beforeBoot": "boot"}})
            with self.assertRaisesRegex(ValueError, "no reboot"):
                route.finish_reboot(d, "job")
            with patch.dict(os.environ, {}, clear=True):
                for event in ("F2", "F3", "F4"):
                    with self.assertRaisesRegex(ValueError, "driver required"):
                        route.interrupt(d, dict(jobId="job", scale="p2", planHash="hash"), "load", [],
                                        event, 0, {})

    @patch("ownership.az")
    def test_unowned_group_stops_all_deletions(self, az):
        tags = dict(project="pggql-tools", purpose="production-simulation", autoDelete="true",
                    ownerId="owner", runId="trial")
        def doc(name):
            return dict(name=name, id="/subscriptions/s/resourceGroups/" + name, subscription="s", tags=tags)
        a, b = doc("a"), doc("b")
        az.side_effect = [True, a, True, dict(b, tags=dict(tags, runId="someone-else"))]
        with self.assertRaisesRegex(ValueError, "tag mismatch"):
            ownership.teardown([a, b], "trial", "s", 0, 1)
        self.assertFalse(any(c.args[:2] == ("group", "delete") for c in az.call_args_list))

    @patch("ownership.az")
    def test_inventory_errors_never_mean_zero(self, az):
        az.side_effect = [False, False, False, subprocess.CalledProcessError(1, "az")]
        with self.assertRaises(subprocess.CalledProcessError):
            ownership.teardown([dict(name="a")], "run", "s", 0, 1)


@unittest.skipUnless(os.getenv("PRODSIM_TEST_WAVE"), "requires fresh local evidence")
class ArtifactTest(unittest.TestCase):
    def test_corruption(self):
        folder = Path(os.environ["PRODSIM_TEST_WAVE"])
        run, wave = folder.parent.name, folder.name
        paths = sorted(folder.glob("*-receipt.json"))
        self.assertTrue(paths)
        for path in paths:
            rec = ev.read(path)
            self.assertEqual(rec.pop("receiptSHA256"), ev.checksum(rec))
            name = rec["routeId"]
            with self.subTest(route=name), tempfile.TemporaryDirectory() as tmp:
                d = Path(tmp) / name
                shutil.copytree(folder / name, d)
                ev.validate(d, run, wave, rec)
                with self.assertRaises(ValueError):
                    ev.validate(d, "another-run", wave, rec)
                bad = copy.deepcopy(rec)
                bad["stages"][1]["startNs"] = rec["endNs"]
                with self.assertRaises(ValueError):
                    ev.validate(d, run, wave, bad)
                cases = [("verify", "tier1", "targetNodes", 0), ("verify", "tier1", "duplicateEdges", None),
                         ("verify", None, "storageSchema", "foreign"),
                         ("rangedigest", None, "actualRoot", "0"*64), ("publish", None, "jobId", "wrong"),
                         ("plan", None, "createdAt", "2020-01-01T00:00:00Z")]
                if rec["scenario"] == "F1":
                    cases += [("F1", None, "exit", 0), ("F1", None, "committed", [160,400]),
                              ("resume", None, "command", "load"), ("resume", None, "edgeRows", 0)]
                elif not rec["scenario"]:
                    cases += [("load", None, "nodeRows", 0), ("load", None, "durationMs", 99999999)]
                for stage, tier, field, value in cases:
                    f = d / (stage + ".json")
                    original = f.read_bytes()
                    doc = json.loads(original)
                    obj = doc[tier] if tier else doc
                    if value is None:
                        del obj[field]
                    else:
                        obj[field] = value
                    f.write_text(json.dumps(doc))
                    with self.assertRaisesRegex(ValueError, "file hash"):
                        ev.validate(d, run, wave, rec)
                    forged = copy.deepcopy(rec)
                    forged["files"][f.name] = ev.sha(f.read_bytes())
                    with self.assertRaises((KeyError, ValueError), msg=field):
                        ev.validate(d, run, wave, forged)
                    f.write_bytes(original)
                (d / "status.json").unlink()
                with self.assertRaisesRegex(ValueError, "artifact list mismatch"):
                    ev.validate(d, run, wave, rec)


if __name__ == "__main__":
    unittest.main()
