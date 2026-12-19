# SPDX-License-Identifier: MIT
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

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
        return dict(routeId=name, rebootGapMs=1 if reboot else None, format=4, targetExecution="solo", revision="r", platform="p",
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
            self.assertEqual(result["coverage"], dict(validated=28, clean=14, recovered=14-n, recoveryOnly=n))
            self.assertEqual(len(result["recoveryOnly"]), n)
            self.assertEqual(len(result["distributions"]), 28-n)
            self.assertFalse(any(d["routeId"].endswith("F4") for d in result["distributions"]))

    def test_other_gaps_are_still_fatal(self):
        for update in (dict(metrics=None), dict(peakRSSBytes=2**31), dict(targetExecution="parallel"),
                       dict(metrics=dict(rebootSampled=True, loaderPeakBytes=100))):
            with self.assertRaises(ValueError):
                self.compare("wave3", lambda trials: trials[0][0].update(update))
        for update in [dict(rebootGapMs=None), dict(peakRSSBytes=2**31),
                       dict(metrics=dict(loaderPeakBytes=100, rebootSampled=False))]:
            with self.assertRaises(ValueError):
                self.compare("wave4", lambda trials: next(r for r in trials[0] if "F4" in r["stageMs"]).update(update))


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

    def test_fixture_and_completed_stage_binding(self):
        import route
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            item = dict(path="input", bytes=3, sha256=ev.sha(b"abc"))
            (d/"input").write_bytes(b"abc")
            ev.save(d/"manifest.json", dict(rootSha256=ev.ROOTS["p0"]["fixture"], files=[item]))
            (d/"plan.json").write_bytes(b"plan")
            (d/"config.yaml").write_bytes(b"config")
            ev.save(d/"pending.json", dict(inputs={p.name: ev.file_sha(p) for p in d.iterdir()}))
            route.verify_fixture(d, d, "p0")
            (d/"input").write_bytes(b"xyz")
            with self.assertRaisesRegex(ValueError, "fixture file"):
                route.verify_fixture(d, d, "p0")
            rec = dict(stages=[])
            ev.save(d/"resume.json", {"nodeRows": 1})
            ev.save(d/"resume-completed.json", dict(prefix=ev.checksum(rec), metrics=dict(stage="resume"),
                                                    files={"resume.json": ev.file_sha(d/"resume.json")}))
            self.assertTrue(route.recover_stage(d, rec, "resume"))
            self.assertFalse(route.recover_stage(d, rec, "verify"))
            (d/"resume.json").write_bytes(b"changed")
            with self.assertRaises(ValueError):
                route.recover_stage(d, dict(stages=[]), "resume")

    def test_service_reuses_original_command_after_boot(self):
        import matrix_service as ms
        with tempfile.TemporaryDirectory() as tmp, patch.object(ms, "SITE", Path(tmp)), \
                patch.object(ms, "disk", return_value="data") as disk, patch.object(ms, "boot") as boot, \
                patch.object(ms, "fingerprint", return_value={}), patch.object(ms.subprocess, "run") as call, \
                patch.object(ms.azure_fault, "metadata"), patch.object(ms, "pending_job") as pending, \
                patch.object(ms, "ready") as ready:
            ev.save(ms.SITE/"arm.json", dict(disk="data", boot="old", hashes={}, wave="drill", run="drill-test",
                                             recovery=True))
            ev.save(ms.SITE/"deployment.json", {})
            boot.return_value = "old"
            call.return_value.returncode = 1
            cmd = ["bash", str(ms.SITE/"matrix.sh")]
            self.assertEqual(ms.run_matrix(), 1)
            call.assert_called_once_with(cmd)
            boot.return_value = "new"
            call.reset_mock()
            disk.return_value = "replacement"
            with self.assertRaises(ValueError):
                ms.run_matrix()
            call.assert_not_called()
            disk.return_value = "data"
            pending.return_value = dict(routeId="pending")
            with contextlib.redirect_stdout(io.StringIO()):
                ms.run_matrix()
            ready.assert_called_once()
            call.assert_called_once_with(cmd + ["--continue-reboot"])

    def test_cosmos_readiness_requires_both_containers(self):
        import matrix_service as ms
        cosmos = dict(endpoint="https://test.documents.azure.com:443/", accountName="test", databaseName="db",
                      verticesContainer="nodes", gremlinContainer="graph")
        with patch.object(ms, "HTTPConnection") as imds, patch.object(ms, "HTTPSConnection") as db:
            token = Mock(status=200)
            token.read.return_value = b'{"access_token":"test"}'
            imds.return_value.getresponse.return_value = token
            for status in (403, 429, 503, 200):
                first, second = Mock(status=200), Mock(status=status)
                first.read.return_value = b'{"id":"nodes"}'
                second.read.return_value = b'{"id":"graph"}'
                db.return_value.getresponse.side_effect = [first, second]
                self.assertEqual(ms.cosmos_ready(cosmos), status == 200)
            with self.assertRaises(ValueError):
                ms.cosmos_ready(dict(cosmos, endpoint="https://other.example.org"))

    def test_only_one_requested_job_on_original_loader(self):
        import matrix_service as ms
        run, pod, wave = "drill-trial", "pod-b", "drill"
        name = "pod-b-p0-postgres-pg19-fault-F3+F4"
        job = ev.identity(run, wave, name)[0]
        state = dict(run=run, wave=wave, pod=pod, recovery=True, revision="rev")
        tags = dict(runId=run, project="pggql-tools", autoDelete="true", purpose="production-simulation",
                    pod=pod, wave=wave)
        group = "rg-pggql-drill-trial-pod-b"
        dep = dict(pod=pod, wave=wave, runId=run, mode="azure", subscription="sub",
                   provisioningState="Succeeded", resourceGroup=group, sourceVm=dict(vmId="src"))
        dep["receiptSHA256"] = ev.checksum(dep)
        vm = dict(subscriptionId="sub", resourceGroupName=group, resourceId="src", name="source-vm",
                  tagsList=[dict(name=k, value=v) for k, v in tags.items()])
        rec = dict(jobId=job, source="postgres", target="pg19", routeId=name, revision="rev")
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            d = folder/name
            d.mkdir()
            ev.save(d/"pending.json", dict(receipt=rec, proof=dict(beforeBoot="before")))
            ev.save(d/"F4-request.json", dict(beforeBoot="before", jobId=job, vmId="src", runId=run))
            self.assertEqual(ms.pending_job(folder, state, dep.copy(), vm, "after"), rec)
            for arm, meta, boot in [(state, vm, "before"), (dict(state, recovery=False), vm, "after"),
                                    (dict(state, revision="changed"), vm, "after"),
                                    (state, dict(vm, resourceId="another"), "after")]:
                with self.assertRaises(ValueError):
                    ms.pending_job(folder, arm, dep.copy(), meta, boot)
            ev.save(d/"F4.json", dict(afterBoot="after"))
            with self.assertRaises(ValueError):
                ms.pending_job(folder, state, dep.copy(), vm, "unexpected")
            ev.save(folder/(name+"-receipt.json"), {})
            with self.assertRaises(ValueError):
                ms.pending_job(folder, state, dep.copy(), vm, "after")
        with patch("matrix_service.os.path.ismount", return_value=False), self.assertRaises(ValueError):
            ms.disk()


class InventoryTest(unittest.TestCase):
    def test_quota_includes_all_three_hosts_and_string_counts(self):
        import deployment as dp
        p = {r+"Sku": "size" for r in dp.ROLES}
        p.update(location="eastus2", availabilityZone="1")
        sku = dict(name="size", family="E", locationInfo=[dict(zones=["1"])], restrictions=[],
                   capabilities=[dict(name="vCPUs", value="16")])
        for used in (52, 53):
            usage = [dict(name=dict(value=k), limit="100", currentValue=str(used)) for k in ("cores", "E")]
            with patch.object(dp, "az", side_effect=[[sku], usage]):
                if used == 52:
                    dp.check_quota(p, "sub")
                else:
                    with self.assertRaisesRegex(ValueError, "insufficient"):
                        dp.check_quota(p, "sub")

    def test_inventory_rejects_wrong_lun_and_single_container_drift(self):
        import deployment as dp
        p = {r+"Sku": "size" for r in dp.ROLES}
        p.update(dataDiskSizeGiB=2048, dataDiskIops=20000, dataDiskMbps=750, availabilityZone="1",
                 deployCosmos=True, cosmosCapacityMode="Provisioned", cosmosMaxAutoscaleThroughput=100000)
        dep = dict(vms=[], disks=[], cosmos=dict(deployed=True, verticesContainer="nosql", edgesContainer="nosql",
                   gremlinContainer="gremlin", observedMaxRU=dict.fromkeys(["gremlin", "nosql"], 100000)))
        for role in dp.ROLES:
            dep[role] = dict(vmId=role, dataDiskId=role+"-disk")
            dep["vms"].append(dict(id=role, size="size", zones=["1"], data=[dict(lun=0, id=role+"-disk")]))
            dep["disks"].append(dict(id=role+"-disk", vm=role, zones=["1"], sku="PremiumV2_LRS",
                                     sizeGiB=2048, iops=20000, mbps=750))
        dp.verify_inventory(dep, p)
        for obj, change in [(dep["vms"][0]["data"][0], dict(lun=1)), (dep["vms"][2], dict(size="other")),
                            (dep["disks"][1], dict(mbps=500)), (dep["disks"][0], dict(iops=10000)),
                            (dep["cosmos"]["observedMaxRU"], dict(gremlin=10000))]:
            with patch.dict(obj, change), self.assertRaises(ValueError):
                dp.verify_inventory(dep, p)


class ArchivingTest(unittest.TestCase):
    def test_archive_reentry_conflict_and_incomplete_route(self):
        import pod_archive as pa
        with tempfile.TemporaryDirectory() as tmp, patch.object(pa, "validate"):
            source, dest = (Path(tmp)/k/"trial"/"wave3" for k in ("src", "dest"))
            source.mkdir(parents=True)
            dest.mkdir(parents=True)
            name = "pod-b-p2-age-pg18"
            (source/name).mkdir()
            (source/name/"data").write_bytes(b"abc")
            (source/"pod-b-p2-age-pg19").mkdir()
            rec = dict(routeId=name, files={"data": ev.sha(b"abc")})
            rec["receiptSHA256"] = ev.checksum(rec)
            ev.save(source/(name+pa.SUFFIX), rec)
            with self.assertRaisesRegex(ValueError, "missing pod"):
                pa.pack(source, "pod-b", {}, io.BytesIO(), "full")
            buf = io.BytesIO()
            pa.pack(source, "pod-b", {}, buf, "partial")
            for _ in range(2):
                buf.seek(0)
                pa.unpack(buf, dest, "pod-b", "partial")
            self.assertEqual(len(list(dest.iterdir())), 2)
            (dest/(name+pa.SUFFIX)).unlink()
            buf.seek(0)
            pa.unpack(buf, dest, "pod-b", "partial")
            digest = ev.file_sha(dest/(name+pa.SUFFIX))
            (source/(name+pa.SUFFIX)).write_bytes(b"{}")
            with self.assertRaisesRegex(ValueError, "changed archived"):
                pa.pack(source, "pod-b", {name: digest}, io.BytesIO(), "partial")
            self.assertEqual(ev.file_sha(dest/(name+pa.SUFFIX)), digest)

    @unittest.skipUnless(os.getenv("PRODSIM_TEST_WAVE"), "requires local evidence")
    def test_incremental_p1_full_validation(self):
        import pod_archive as pa
        source = Path(os.environ["PRODSIM_TEST_WAVE"])
        if source.name != "wave2":
            self.skipTest("requires P1")
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp)/source.parent.name/"wave2"
            dest.mkdir(parents=True)
            buf = io.BytesIO()
            pa.pack(source, "pod-a", {}, buf, "full")
            buf.seek(0)
            pa.unpack(buf, dest, "pod-a", "full")
            known = {n: ev.file_sha(p) for n, p in pa.receipts(dest, "pod-a").items()}
            self.assertEqual(len(known), 12)
            empty = io.BytesIO()
            pa.pack(source, "pod-a", known, empty, "full")
            self.assertLess(len(empty.getvalue()), 1024)
            (dest/next(iter(known))/"manifest.json").write_bytes(b"bad")
            empty.seek(0)
            with self.assertRaisesRegex(ValueError, "file hash"):
                pa.unpack(empty, dest, "pod-a", "full")


class MonitorTest(unittest.TestCase):
    def test_ssh_returns_before_service(self):
        # Actual polling loop with an SSH connection returning before systemd has started the unit.
        script = (SCRIPTS/"orchestrate-pod.sh").read_text()
        loop = script[script.index("run_remote_resilient() {"):script.index("collect_pod() {")]
        stub = """
set -euo pipefail
REATTACH=true CONTINUE_REBOOT=false POD=pod-b WAVE=drill PRODSIM_RUN_ID=drill-test
SSH_OPTS=(-q)
ADMIN_USER=user SRC_PUB_IP=loader
log_error() { echo "$*" >&2; }
sleep() { :; }
ssh() {
    read -r line || exit 2
    echo "$line"
}
"""
        # Each poll forks several tools. Keep the exact poll limit below and allow
        # for slow process startup on a busy host. The real sleeps are stubbed.
        for events, status in [(["EXITED_NO_RC", "RUNNING", "RC__ 0"], 0),
                               (["EXITED_NO_RC", "RC__ 1"], 1), (["EXITED_NO_RC"] * 20, 1)]:
            lines = "".join("__ORCH_" + e + ("" if " " in e else "__") + "\n" for e in events)
            result = subprocess.run(["bash", "-c", stub + loop + 'run_remote_resilient clean-matrix ""'],
                                    input=lines, capture_output=True, text=True, timeout=60)
            self.assertEqual(result.returncode, status, result.stderr)


class CleanOnlyTest(unittest.TestCase):
    @unittest.skipUnless(os.getenv("PRODSIM_TEST_WAVE"), "requires local evidence")
    def test_requires_explicit_clean_only_and_all_clean_receipts(self):
        import shutil
        src = Path(os.environ["PRODSIM_TEST_WAVE"])
        if src.name != "wave2":
            self.skipTest("requires P1")
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp)
            for file in src.glob("pod-*"):
                if "-fault-" not in file.name:
                    if file.is_dir():
                        shutil.copytree(file, dest/file.name)
                    else:
                        shutil.copyfile(file, dest/file.name)
            with self.assertRaisesRegex(ValueError, "matrix missing"):
                ev.collect(dest, src.name, src.parent.name)
            rows = ev.collect(dest, src.name, src.parent.name, clean_only=True)
            self.assertEqual(len(rows), 14)
            (dest/(rows[0]["routeId"] + "-receipt.json")).unlink()
            with self.assertRaisesRegex(ValueError, "matrix missing"):
                ev.collect(dest, src.name, src.parent.name, clean_only=True)


class PublishedPlanTest(unittest.TestCase):
    folder = SCRIPTS.parent/"results"/"azure-p2-p3-plan-202701"

    def rows(self, name):
        import csv
        with (self.folder/name).open(newline="") as f:
            return list(csv.DictReader(f))

    def test_plan_totals_and_time(self):
        rows = self.rows("estimates.csv")
        self.assertEqual(len(rows), 6)
        for item in rows:
            self.assertAlmostEqual(float(item["elapsed_h"]), max(float(item[k]) for k in
                                   ("JapanEast_h", "EastUS2_h", "WestUS2_h")), places=5)
            cost = sum(float(item[k+"_USD"]) for k in
                       ("vm", "disk", "ipv4", "bastion", "cosmos_RU", "cosmos_storage"))
            self.assertAlmostEqual(cost, float(item["total_USD"]), places=5)
            self.assertAlmostEqual(2*cost, float(item["twice_USD"]), places=5)
        base = [r for r in rows if r["scenario"] == "base"]
        self.assertAlmostEqual(2*sum(float(r["elapsed_h"]) for r in base), 193.43, places=2)
        self.assertAlmostEqual(sum(float(r["twice_USD"]) for r in base), 6514.78, places=2)

    def test_published_drill(self):
        rows = self.rows("drill.csv")
        self.assertEqual(sorted(r["route"] for r in rows), sorted(ev.matrix("drill")))
        self.assertEqual(len({r["receiptSHA256"] for r in rows}), 8)
        for r in rows:
            self.assertEqual(r["status"], "PASS")
            self.assertEqual(int(r["committedBeforeFinalLoad"]) + int(r["written"]), 458000)
            self.assertEqual((r["verified"], r["leaves"], r["replayed"]), ("458000", "18", "0"))
            self.assertEqual(r["rangeRoot"], ev.ROOTS["p0"]["range"])
            if r["scenario"]:
                self.assertGreaterEqual(int(r["downMs"]), 45000)
                self.assertNotEqual(int(r["failedExit"]), 0)
                self.assertLess(0, int(r["firstCommitted"]))
                self.assertLess(int(r["firstCommitted"]), int(r["committedBeforeFinalLoad"]))
                self.assertGreater(int(r["written"]), 0)
            reboot = r["route"].endswith("F4")
            self.assertEqual(r["bootChanged"], str(reboot))
            self.assertEqual(float(r["gapMs"] or 0) > 0, reboot)
