# SPDX-License-Identifier: MIT
import copy
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import azure_fault as fault
import evidence as ev


class FaultDriverTests(unittest.TestCase):
    def setUp(self):
        tags = dict(runId="trial", project="pggql-tools", autoDelete="true",
                    purpose="production-simulation", pod="pod-a", wave="wave4")
        self.dep = dict(pod="pod-a", wave="wave4", runId="trial", mode="azure", subscription="sub",
                        provisioningState="Succeeded", resourceGroup="rg", sourceVm=dict(vmId="src"),
                        targetPg19Vm=dict(vmId="dest"))
        self.dep["receiptSHA256"] = ev.checksum(self.dep)
        self.vm = dict(subscriptionId="sub", resourceGroupName="rg", resourceId="src", name="source-vm",
                       tagsList=[dict(name=k, value=v) for k, v in tags.items()])
        self.name = "pod-a-p3-csv-pg19-fault-F3+F4"
        self.job = ev.identity("trial", "wave4", self.name)[0]

    def test_instance_fence(self):
        def check(vm, event="F4", job=None, role="sourceVm"):
            return fault.authorize(copy.deepcopy(self.dep), vm, role, event, "trial", "csv", "pg19", job or self.job)
        self.assertEqual(check(self.vm), self.name)
        for k in ("name", "resourceId", "resourceGroupName", "subscriptionId", "tagsList"):
            with self.assertRaises(ValueError):
                check(dict(self.vm, **{k: [] if k == "tagsList" else "wrong"}))
        with self.assertRaises(ValueError):
            check(self.vm, job="wrong")
        with self.assertRaises(ValueError):
            check(self.vm, event="F2")
        target = dict(self.vm, resourceId="dest", name="target-pg19-vm")
        self.assertEqual(check(target, event="F3", role="targetPg19Vm"), self.name)
        with self.assertRaises(ValueError):
            check(target, role="targetPg19Vm")

    @patch("azure_fault.time.sleep")
    @patch("azure_fault.time.monotonic_ns", side_effect=[0, 0, 44999999999, 45000000000])
    def test_outage_duration(self, clock, sleep):
        self.assertEqual(fault.observe(lambda: True), dict(downMs=45000, failedProbes=3))

    @patch("azure_fault.wait_up")
    @patch("azure_fault.reachable", return_value=True)
    @patch("azure_fault.subprocess.run")
    def test_restore_on_failed_probe(self, run, reachable, wait):
        with self.assertRaisesRegex(ValueError, "available during"):
            fault.docker_outage("postgres", self.job)
        self.assertIn(["docker", "start", "sim-postgres-src"], [c.args[0] for c in run.call_args_list])
        self.assertEqual(run.call_args_list[0].args[0][0], "systemd-run")

    @patch("azure_fault.observe")
    def test_reader_ack_required(self, observe):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            observe.return_value = dict(downMs=45001)
            with self.assertRaises(FileNotFoundError):
                fault.reader_outage(d, self.job)
            self.assertFalse((d / "F2.offline").exists())
            def observed(is_down):
                self.assertTrue(is_down())
                (d / "F2.blocked").write_text(self.job)
                return dict(downMs=45001)
            observe.side_effect = observed
            self.assertEqual(fault.reader_outage(d, self.job)["method"], "reader-offline")
            self.assertFalse((d / "F2.offline").exists())

    @patch("azure_fault.subprocess.run")
    @patch("azure_fault.metadata")
    @patch("azure_fault.sys.platform", "linux")
    @patch("azure_fault.os.geteuid", return_value=0)
    def test_no_reboot_without_consent(self, uid, metadata, run):
        metadata.return_value = self.vm
        with tempfile.TemporaryDirectory() as tmp, patch.object(fault, "SITE", Path(tmp)):
            d = Path(tmp) / "trial" / "wave4" / self.name
            d.mkdir(parents=True)
            ev.save(Path(tmp) / "deployment.json", self.dep)
            ev.save(d / "pending.json", {})
            with patch.dict(os.environ, {"PRODSIM_ROUTE_DIR": str(d)}, clear=True):
                with self.assertRaisesRegex(ValueError, "reboot not authorized"):
                    fault.main(["F4", "trial", "csv", "pg19", self.job])
        run.assert_not_called()
