# SPDX-License-Identifier: MIT
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import evidence as ev
import target_stats


SCRIPTS = Path(__file__).resolve().parent


class QualificationTest(unittest.TestCase):
    def sample(self, name):
        reboot = name.endswith("F4")
        command = "resume" if "-fault-" in name else "load"
        settings = dict.fromkeys(target_stats.TRACKING, "on")
        settings["wal_compression"] = "zstd"
        stages = [command, "verify"] + (["F4"] if reboot else [])
        return dict(routeId=name, format=4, targetExecution="solo", revision="r", platform="p",
                    binaries={}, workers=4, batchRows=10000, peakRSSBytes=100,
                    metrics=dict(loaderPeakBytes=100, rebootSampled=reboot),
                    phaseMs={command: {"edges": 1}}, stageMs=dict.fromkeys(stages, 5),
                    activity={s: dict(startNs=1, endNs=2, sourceCPU={}) for s in stages},
                    postgres={s: dict(settings=settings, settingsChanged=False, delta={}) for s in stages})

    def compare(self, wave, change=None):
        trials = [[self.sample(n) for n in sorted(ev.matrix(wave))] for _ in range(2)]
        if change:
            change(trials)
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "summary.json"
            with patch.object(ev, "collect", side_effect=trials), patch.object(ev, "markdown", return_value=[]), \
                    patch("sys.argv", ["collect", "--wave", wave, "--run-id", "a", "--compare-run", "b",
                                       "--performance", "--output-json", str(dest)]), contextlib.redirect_stdout(io.StringIO()):
                ev.main()
            return ev.read(dest)

    def test_reboot_is_recovery_only_without_losing_matrix(self):
        for wave, n in [("wave3", 3), ("wave4", 7)]:
            result = self.compare(wave)
            self.assertEqual([len(t) for t in result["trials"]], [28, 28])
            self.assertEqual(len(result["recoveryOnly"]), n)
            self.assertEqual(len(result["distributions"]), 28-n)
            self.assertFalse(any(d["routeId"].endswith("F4") for d in result["distributions"]))

    def test_other_gaps_are_still_fatal(self):
        for update in (dict(metrics=None), dict(peakRSSBytes=2**31), dict(targetExecution="parallel"),
                       dict(metrics=dict(rebootSampled=True, loaderPeakBytes=100))):
            with self.assertRaises(ValueError):
                self.compare("wave3", lambda trials: trials[0][0].update(update))
        with self.assertRaises(ValueError):
            self.compare("wave4", lambda trials: next(r for r in trials[0] if "F4" in r["stageMs"])["metrics"].update(rebootSampled=False))


class DeploymentTest(unittest.TestCase):
    def test_preview_uses_typed_overrides(self):
        with tempfile.TemporaryDirectory() as tmp:
            az = Path(tmp) / "az"
            az.write_text('#!/bin/sh\ntest "$1 $2" = "bicep build"\n')
            az.chmod(0o755)
            env = dict(os.environ, PATH=tmp + ":" + os.environ["PATH"], PRODSIM_RUN_ID="trial", RESULTS_ROOT=tmp)
            for wave, size, iops, mbps in [("wave3", 2048, 20000, 750), ("wave4", 4096, 40000, 1000)]:
                for pod in ("pod-a", "pod-b", "pod-c"):
                    dest = Path(tmp) / (pod + wave)
                    sku = "Standard_E16bs_v5"
                    cmd = ["bash", SCRIPTS/"deploy-azure-pod.sh", "--wave", wave, "--pod", pod, "--dry-run",
                           "--location", "eastus2", "--output", dest, "--ssh-public-key", "dummy-key",
                           "--allowed-admin-cidr", "192.0.2.1/32", "--source-vm-sku", sku,
                           "--target-pg18-vm-sku", sku, "--target-pg19-vm-sku", sku, "--data-disk-size-gib", str(size),
                           "--data-disk-iops", str(iops), "--data-disk-mbps", str(mbps),
                           "--deploy-cosmos", str(pod == "pod-c").lower(), "--cosmos-capacity-mode", "Provisioned",
                           "--cosmos-max-autoscale-throughput", "100000"]
                    subprocess.run(cmd, env=env, check=True, capture_output=True)
                    doc = ev.read(dest)
                    self.assertEqual(doc.pop("receiptSHA256"), ev.checksum(doc))
                    params = doc["parameters"]
                    for k, v in dict(wave=wave, location="eastus2", sourceVmSku=sku, targetPg18VmSku=sku,
                                     targetPg19VmSku=sku, dataDiskSizeGiB=size, dataDiskIops=iops, dataDiskMbps=mbps,
                                     cosmosCapacityMode="Provisioned", deployCosmos=pod == "pod-c",
                                     cosmosMaxAutoscaleThroughput=100000).items():
                        self.assertEqual(params[k], v)
                    self.assertNotIn("dummy-key", json.dumps(doc))


class ContinuationTest(unittest.TestCase):
    def test_reenter_after_f4_before_receipt(self):
        import route
        with tempfile.TemporaryDirectory() as tmp, patch("route.boot", return_value="new"), \
                patch("route.checkpoint", return_value=[1, 2]), patch("route.snapshot", return_value={"x": 3}) as sample:
            d = Path(tmp)
            ev.save(d/"pending.json", dict(receipt=dict(jobId="job", stages=[]), proof=dict(beforeBoot="old"),
                                           startNs=1, partial={}))
            first = route.finish_reboot(d, "job")
            self.assertEqual(route.finish_reboot(d, "job"), first)
            self.assertEqual(sample.call_count, 1)
            with patch("route.boot", return_value="unplanned"), self.assertRaises(ValueError):
                route.finish_reboot(d, "job")
