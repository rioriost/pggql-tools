# SPDX-License-Identifier: MIT
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import azure_fault
import deployment
import evidence as ev
import matrix_service as service

HERE = Path(__file__).resolve().parent


class BastionDrillTests(unittest.TestCase):
    def test_isolated_p0_matrix(self):
        self.assertEqual(sum(len(set(ev.matrix(w))) for w in ev.SCALES if w != "wave0"), 126)
        for wave, pod, n in (("drill-a", "pod-a", 12), ("drill-c", "pod-c", 8)):
            routes = list(ev.matrix(wave))
            self.assertEqual(len(set(routes)), n)
            self.assertTrue(all(name.startswith(pod + "-p0-") for name in routes))
            self.assertEqual(sum(r.endswith("F1+F2") for r in routes), n//4)
            self.assertEqual(sum(r.endswith("F3+F4") for r in routes), n//4)
            with self.assertRaises(ValueError):
                ev.scenarios("p3", ev.SOURCES[pod][0], "pg19", wave)
            with self.assertRaises(ValueError):
                ev.scenarios("p0", "postgres", "pg19", wave)

    def test_deployment_rejects_cross_pod_and_cosmos_mistakes(self):
        for suffix in ("a", "c"):
            pod = "pod-" + suffix
            wave = "drill-" + suffix
            base = ev.read(next((HERE.parent/"infra/parameters").glob(pod + "-*.json")))
            args = dict(runId="drill-test", podName=pod, wave=wave)
            params = deployment.resolve(base, args)
            self.assertEqual(params["deployCosmos"], suffix == "c")
            self.assertEqual(params["dataDiskSizeGiB"], 256)
            self.assertEqual(params["sourceVmSku"], "Standard_E8ds_v5")
            for change in (dict(runId="regular"), dict(wave="drill"),
                           dict(deployCosmos="false" if suffix == "c" else "true")):
                with self.assertRaises(ValueError):
                    deployment.resolve(base, dict(args, **change))

    def test_vm_ownership_per_drill(self):
        run = "drill-test"
        for wave, pod in [("drill-a", "pod-a"), ("drill-c", "pod-c")]:
            group = "rg-pggql-"+run+"-"+pod
            tags = dict(runId=run, project="pggql-tools", autoDelete="true", purpose="production-simulation",
                        pod=pod, wave=wave)
            vm = dict(subscriptionId="sub", resourceGroupName=group, resourceId="src", name="source-vm",
                      tagsList=[dict(name=k, value=v) for k, v in tags.items()])
            dep = dict(pod=pod, wave=wave, runId=run, mode="azure", subscription="sub",
                       provisioningState="Succeeded", resourceGroup=group, sourceVm=dict(vmId="src"))
            for src in ev.SOURCES[pod]:
                for target in ("pg18", "pg19"):
                    route = ev.route(pod, "p0", src, target, ev.scenarios("p0", src, target, wave))
                    job = ev.identity(run, wave, route)[0]
                    event = "F2" if target == "pg18" else "F4"

                    def authorize(doc, action=event):
                        return azure_fault.authorize(dict(doc, receiptSHA256=ev.checksum(doc)), vm, "sourceVm",
                                                     action, run, src, target, job)

                    self.assertEqual(authorize(dep), route)
                    with self.assertRaises(ValueError):
                        authorize(dict(dep, resourceGroup="other"))
                    with self.assertRaises(ValueError):
                        authorize(dep, "F4" if target == "pg18" else "F2")

    def test_no_direct_ssh_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, RESULTS_ROOT=tmp, WORK_ROOT=tmp, PRODSIM_RUN_ID="drill-test")
            result = subprocess.run(["bash", HERE/"orchestrate-pod.sh", "--wave", "drill-c", "--pod", "pod-c",
                                     "--allow-loader-reboot", "--bastion-port", "32001"], capture_output=True,
                                    text=True, env=env)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("requires the Bastion tunnels", result.stderr)
            for pod in ("a", "c"):
                result = subprocess.run(["bash", HERE/"collect-azure-pod.sh", "--wave", "drill-"+pod,
                                         "--pod", "pod-"+pod], capture_output=True, text=True, env=env)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("requires the Bastion tunnel", result.stderr)

    def test_postboot_proof(self):
        checks = {"verticesContainer": 200, "gremlinContainer": 200}
        rec = dict(routeId="route", jobId="job")
        proof = dict(afterBoot="boot-2", observedNs=5)
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, INVOCATION_ID="a"*32), \
                patch.object(service.time, "time_ns", return_value=4), \
                patch.object(service.subprocess, "check_output", return_value="exec\n"):
            folder = Path(root)
            (folder/"route").mkdir()
            service.readiness_proof(folder, rec, "boot-2", checks, 2)
            info = ev.read(folder/"route"/"F4-ready.json")
            ev.verify_readiness(info, proof, "pod-c", "job", 1)
            for change in (dict(afterBoot="boot-1"), dict(jobId="other"), dict(serviceType="oneshot"),
                           dict(invocation=""), dict(startedNs=0), dict(endNs=6), dict(cosmos={}),
                           dict(cosmos=dict(checks, gremlinContainer=403))):
                with self.assertRaises(ValueError):
                    ev.verify_readiness(dict(info, **change), proof, "pod-c", "job", 1)
            with self.assertRaises(ValueError):
                service.readiness_proof(folder, rec, "boot-3", checks, 6)


class RecoveryTest(unittest.TestCase):
    def test_arm_timing_and_identity(self):
        config = dict(podName="pod-a", runId="drill-test", dataDiskIops=6000)
        owner = dict(name="group", id="/owned", tags=dict(pod="pod-a"))
        doc = dict(id="/owned/providers/Microsoft.Resources/deployments/test", name="test", properties=dict(
            provisioningState="Succeeded", parameters={k: dict(value=v) for k, v in config.items()},
            timestamp="2026-12-18T12:59:31.363605+00:00", duration="PT11M13.3542191S"))
        with patch.object(deployment, "existing", return_value=True) as exists:
            def recover(params):
                return deployment.recovered_timing(doc, owner, "test", params, "sub", "group")
            timing = recover(config)
            self.assertEqual(timing["durationMs"], 673354)
            self.assertEqual(timing["startedAt"], "2026-12-18T12:48:18.009386+00:00")
            for change in (dict(podName="pod-c"), dict(runId="other"), dict(dataDiskIops=8000)):
                with self.assertRaises(ValueError):
                    recover(dict(config, **change))
            with patch.dict(doc["properties"], provisioningState="Running"), self.assertRaises(ValueError):
                recover(config)
            with patch.dict(doc, id="/wrong"), self.assertRaises(ValueError):
                recover(config)
            exists.return_value = False
            with self.assertRaises(ValueError):
                recover(config)

    def test_live_script_edit_does_not_change_receipt_path(self):
        # An in-place edit can shift the unread suffix while bash waits on ARM.
        # Run just the live block in an isolated copy. No Azure commands are executed.
        source = (HERE/"deploy-azure-pod.sh").read_text()
        block = source[source.index("finish_deployment() {"):]
        prefix = """
set -eu
OUTPUT_PATH=receipt.json POD=pod-a WAVE=drill-a RECOVER=false RUN_ROOT=. PRODSIM_RUN_ID=drill-test
RG_NAME=rg LOCATION=here SCRIPT_DIR=. TEMPLATE_FILE=main PRODSIM_DIR=. subscription=sub
effective=params STARTED_AT=then START_MS=0
epoch_ms() { echo 1; }
utc_now() { echo now; }
log_info() { :; }
log_step() { :; }
python3() {
    if [ "$1" = -c ]; then echo sub; elif [ "$1" = - ]; then cat >/dev/null;echo ok; fi
}
az() {
    if [ "$1 $2 ${3-}" = "deployment group create" ]; then
        # Rewrite the same inode after bash has begun reading the file.
        { printf '%s\\n' '# added while waiting for the deployment'; cat original; } > live
    fi
    echo '{}'
}
write_json_receipt() { printf '%s' "$2" > "$1"; }
"""
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            for name in ("original", "live"):
                (d/name).write_text(prefix + block)
            subprocess.run(["bash", "live"], cwd=d, check=True, capture_output=True)
            self.assertNotEqual((d/"live").read_bytes(), (d/"original").read_bytes())
            self.assertEqual((d/"receipt.json").read_text(), "ok")


class TunnelTests(unittest.TestCase):
    def test_stale_bastion_connection_has_bounded_keepalive(self):
        # Inspect the OpenSSH configuration locally, without opening a connection.
        command = 'source "$1"; ssh -G -F /dev/null "${PRODSIM_SSH_LIVENESS[@]}" localhost'
        result = subprocess.run(["bash", "-c", command, "probe", HERE/"common.sh"],
                                capture_output=True, text=True, check=True)
        config = dict(line.split(" ", 1) for line in result.stdout.splitlines() if " " in line)
        interval = int(config["serveraliveinterval"])
        self.assertGreater(interval, 0)
        self.assertLessEqual(interval * (1 + int(config["serveralivecountmax"])), 20)
        self.assertEqual(config["batchmode"], "yes")

class PublishedDrillTests(unittest.TestCase):
    def test_verified_recovery_results(self):
        import csv
        path = HERE.parent/"results"/"azure-p0-bastion-20261218"/"drill.csv"
        with path.open(newline="") as f:
            rows = list(csv.DictReader(f))
        self.assertCountEqual([r["route"] for r in rows], [*ev.matrix("drill-a"), *ev.matrix("drill-c")])
        self.assertEqual(len({r["receiptSHA256"] for r in rows}), 20)
        p0 = ev.ROOTS["p0"]
        for r in rows:
            with self.subTest(route=r["route"]):
                self.assertEqual(r["route"], ev.route(r["pod"], "p0", r["source"], r["target"], r["scenario"]))
                self.assertRegex(r["receiptSHA256"], r"^[a-f0-9]{64}$")
                self.assertEqual((r["status"], r["replayed"], r["batch"], r["workers"]), ("PASS", "0", "500", "4"))
                self.assertEqual(int(r["verified"]), p0["rows"])
                self.assertEqual(int(r["leaves"]), p0["leaves"])
                self.assertEqual(r["rangeRoot"], p0["gremlin" if r["source"] == "gremlin" else "range"])
                committed = int(r["committedBeforeFinalLoad"])
                self.assertEqual(committed + int(r["written"]), p0["rows"])
                self.assertGreater(int(r["written"]), 0)
                reboot = r["scenario"] == "F3+F4"
                self.assertEqual(r["bootChanged"], str(reboot))
                self.assertEqual(r["serviceType"], "exec" if reboot else "")
                code = "200" if reboot and r["pod"] == "pod-c" else ""
                self.assertEqual((r["nosqlHTTP"], r["gremlinHTTP"]), (code, code))
                if reboot:
                    self.assertGreater(float(r["gapMs"]), float(r["readinessMs"]))
                    self.assertGreater(float(r["readinessMs"]), 0)
                if not r["scenario"]:
                    self.assertEqual(committed, 0)
                    continue
                self.assertGreaterEqual(int(r["downMs"]), 45000)
                self.assertNotEqual(int(r["failedExit"]), 0)
                self.assertGreater(int(r["firstCommitted"]), 0)
                self.assertLess(int(r["firstCommitted"]), committed)
                reader_fault = not reboot and r["source"] in ("csv", "cosmos", "gremlin")
                self.assertEqual(r["method"], "reader-offline" if reader_fault else "docker-stop")
                self.assertEqual(r["killExit"], "" if reboot else "-9")
