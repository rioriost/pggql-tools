# SPDX-License-Identifier: MIT
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import azure_fault
import evidence as ev
import live_cosmos as live


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.rec = dict(jobId="job", source="cosmos", scenario="live429",
                        stages=[dict(stage="load", startNs=0, endNs=30*10**9)])
        self.proof = dict(jobId="job", source="cosmos", deployment="a"*64, maxRU=1000)
        self.throttle = dict(call=1, attempt=1, synthetic=False, status=429, activity="b"*64,
                             observedNs=3*10**9, waitNs=10**8, retryAfterMs=100, failure="", request="c"*64)
        self.ok = dict(self.throttle, attempt=2, status=200, observedNs=16*10**9, waitNs=0, retryAfterMs=0)

    def test_actual_throttle_only(self):
        live.verify_live(self.rec, self.proof, [self.throttle, self.ok])
        for change in (dict(synthetic=True), dict(activity=""), dict(retryAfterMs=101), dict(observedNs=-1),
                       dict(failure="body"), dict(status=503), dict(attempt=2)):
            with self.assertRaises(ValueError):
                live.verify_live(self.rec, self.proof, [dict(self.throttle, **change), self.ok])
        for pages in ([], [self.throttle], [dict(self.ok, attempt=1)],
                      [self.throttle, dict(self.ok, request="e"*64)],
                      [self.throttle, dict(self.ok, call=2)]):
            with self.assertRaises(ValueError):
                live.verify_live(self.rec, self.proof, pages)

    def test_cut_requires_transport_failures_and_recovery(self):
        rec = dict(self.rec, scenario="network")
        proof = dict(self.proof, startNs=2*10**9, endNs=14*10**9, committed=500, packets=9, maxRU=10000)
        first = dict(self.throttle, status=0, activity="", retryAfterMs=0, failure="transport")
        second = dict(first, attempt=2, status=200, failure="body", observedNs=8*10**9)
        pages = [first, second, dict(self.ok, attempt=3)]
        live.verify_live(rec, proof, pages)
        for change in (dict(packets=0), dict(committed=0), dict(endNs=13*10**9), dict(startNs=4*10**9),
                       dict(jobId="different"), dict(maxRU=1000)):
            with self.assertRaises(ValueError):
                live.verify_live(rec, dict(proof, **change), pages)
        with self.assertRaises(ValueError):
            live.verify_live(rec, proof, [first, self.ok])
        with self.assertRaises(ValueError):
            live.verify_live(rec, proof, [first, second, dict(self.ok, attempt=3, observedNs=11*10**9)])

    def test_transition_errors_do_not_prove_the_cut(self):
        rec = dict(self.rec, scenario="network")
        proof = dict(self.proof, installRequestedNs=1999000000, startNs=2*10**9, removeRequestedNs=14*10**9,
                     endNs=14001000000, committed=500, packets=9, maxRU=10000)
        first = dict(self.throttle, status=200, activity="", retryAfterMs=0, failure="body",
                     observedNs=2*10**9 - 452000)
        second = dict(first, attempt=2, status=0, failure="transport", observedNs=8*10**9)
        last = dict(self.ok, attempt=3)
        with self.assertRaisesRegex(ValueError, "network cut"):
            live.verify_live(rec, proof, [first, second, last])
        third = dict(second, attempt=3, observedNs=14000500000)
        with self.assertRaisesRegex(ValueError, "network cut"):
            live.verify_live(rec, proof, [first, second, third, dict(last, attempt=4)])
        live.verify_live(rec, proof, [first, second, dict(third, observedNs=12*10**9), dict(last, attempt=4)])

    @patch("live_cosmos.nft")
    def test_counter_error_still_removes_private_rule(self, nft):
        cut = live.NetworkCut("12345678-abcd", lambda: 500)
        cut.poll()
        rule = nft.call_args.kwargs["input"]
        self.assertIn("443 timeout 20s", rule)
        self.assertIn(f"meta skgid {cut.gid} tcp dport @ports", rule)
        nft.side_effect = [ValueError("counter"), ""]
        with self.assertRaises(ValueError):
            cut.restore()
        nft.assert_called_with("delete", "table", "inet", cut.table)

    def test_live_matrix_and_vm_scope(self):
        self.assertEqual(len(set(ev.matrix("drill-live"))), 8)
        run = "drill-unit"
        tags = dict(runId=run, project="pggql-tools", autoDelete="true", purpose="production-simulation",
                    pod="pod-c", wave="drill-live")
        group = f"rg-pggql-{run}-pod-c"
        vm = dict(subscriptionId="sub", resourceGroupName=group, resourceId="src", name="source-vm",
                  tagsList=[dict(name=k, value=v) for k, v in tags.items()])
        dep = dict(pod="pod-c", wave="drill-live", runId=run, mode="azure", subscription="sub",
                   provisioningState="Succeeded", resourceGroup=group, sourceVm=dict(vmId="src"))
        dep["receiptSHA256"] = ev.checksum(dep)
        for source in ("cosmos", "gremlin"):
            for target in ("pg18", "pg19"):
                for scenario in ev.LIVE_SCENARIOS:
                    name = ev.route("pod-c", "p0", source, target, scenario)
                    job, _ = ev.identity(run, "drill-live", name)
                    self.assertEqual(azure_fault.authorize(dep.copy(), vm, "sourceVm", scenario,
                                                           run, source, target, job), name)
                    for role, event in [("targetPg19Vm", scenario), ("sourceVm", "F4")]:
                        with self.assertRaises(ValueError):
                            azure_fault.authorize(dep.copy(), vm, role, event, run, source, target, job)

    @patch("ownership.account", return_value="sub")
    @patch("ownership.existing", return_value=True)
    @patch("ownership.az")
    def test_limit_only_the_owned_container(self, az, exists, account):
        run = "drill-test"
        group = f"rg-pggql-{run}-pod-c"
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, PRODSIM_RUN_ID=run):
            path = Path(root)/"drill-live"/"pod-c-deployment.json"
            path.parent.mkdir()
            owner = Path(root)/"owners"/"pod-c.json"
            owner.parent.mkdir()
            ev.save(owner, dict(tags=dict(pod="pod-c"), name=group))
            cosmos = dict(accountId="/account", accountName="acct", verticesContainer="data",
                          databaseName="db", observedMaxRU={"data": 10000})
            dep = dict(mode="azure", runId=run, provisioningState="Succeeded", resourceGroup=group,
                       wave="drill-live", subscription="sub", pod="pod-c", cosmos=cosmos)
            ev.save(path, dict(dep, receiptSHA256=ev.checksum(dep)))
            db = dict(id="/account", name="acct", tags=dict(runId=run))
            def observed(n):
                return dict(resource=dict(autoscaleSettings=dict(maxThroughput=n)))
            az.side_effect = [[db], observed(10000), {}, observed(1000)]
            self.assertEqual(live.lower_cap(path, "cosmos")["maxRU"], 1000)
            args = az.call_args_list[2].args
            self.assertIn("update", args)
            self.assertEqual(args[-4:], ("-n", "data", "--max-throughput", "1000"))
            az.side_effect = [[dict(db, tags=dict(runId="other"))]]
            with self.assertRaises(ValueError):
                live.lower_cap(path, "cosmos")
            exists.return_value = False
            with self.assertRaises(ValueError):
                live.lower_cap(path, "cosmos")

    def test_controller_waits_for_selected_container(self):
        import subprocess
        script = Path(__file__).with_name("orchestrate-pod.sh").read_text()
        loop = script[script.index("run_remote_resilient() {"):script.index("collect_pod() {")]
        stub = """
set -euo pipefail
REATTACH=true CONTINUE_REBOOT=false POD=pod-c WAVE=drill-live PRODSIM_RUN_ID=drill-test
SSH_OPTS=(-q)
ADMIN_USER=user SRC_PUB_IP=loader SCRIPT_DIR=. DEPLOY_RECEIPT=receipt
python3() {
    [ "$1 $2 $3" = "./live_cosmos.py receipt gremlin" ] || exit 2
    echo cap
}
ssh() {
    case "$*" in
        *"sudo tee"*) read -r value; echo "$value $*" ;;
        *) echo "__ORCH_CAP__gremlin"; echo "__ORCH_RC__ 0" ;;
    esac
}
"""
        result = subprocess.run(["bash", "-c", stub + loop + "\nrun_remote_resilient test script"],
                                text=True, timeout=60, capture_output=True, check=True)
        self.assertIn("cap -q user@loader", result.stdout)
        self.assertIn("/etc/pggql-sim/gremlin-cap.json", result.stdout)
        self.assertNotIn("cosmos-cap.json", result.stdout)


class PublishedLiveTrials(unittest.TestCase):
    def test_retries_and_replay(self):
        import csv
        from datetime import datetime

        folder = Path(__file__).resolve().parent.parent/"results"/"azure-p0-cosmos-live-20261219"

        def rows(name):
            with (folder/name).open(newline="") as f:
                return list(csv.DictReader(f))

        def timestamp(value):
            return datetime.fromisoformat(value.replace("Z", "+00:00"))

        routes = rows("routes.csv")
        events = rows("retries.csv")
        self.assertCountEqual([r["route"] for r in routes], ev.matrix("drill-live"))
        self.assertEqual(len({r["receiptSHA256"] for r in routes}), 8)
        self.assertEqual({r["route"] for r in routes}, {e["route"] for e in events})
        responses = set()
        for r in routes:
            name = r["route"]
            self.assertEqual(name, ev.route("pod-c", "p0", r["source"], r["target"], r["scenario"]))
            self.assertEqual((r["status"], r["replayed"]), ("PASS", "0"))
            self.assertEqual((r["written"], r["verified"], r["leaves"]), ("458000", "458000", "18"))
            self.assertEqual(r["rangeRoot"], ev.ROOTS["p0"]["gremlin" if r["source"] == "gremlin" else "range"])
            retries = [e for e in events if e["route"] == name]
            if r["scenario"] == "network":
                count = sum(e["inCutWindow"] == "True" for e in retries)
                self.assertEqual(count, int(r["inCutFailures"]))
                self.assertGreaterEqual(count, 2)
            pages = {e["page"] for e in retries}
            self.assertEqual(len(pages), int(r["retriedPages"]))
            self.assertEqual(sum(e["status"] == "429" for e in retries), int(r["http429"]))
            for error in ("transport", "body"):
                self.assertEqual(sum(e["failure"] == error for e in retries), int(r[error+"Errors"]))
            self.assertLessEqual(abs(sum(float(e["waitMs"]) for e in retries) - float(r["sumWaitMs"])), 0.01)
            for page in pages:
                attempts = [e for e in retries if e["page"] == page]
                self.assertEqual(len({e["requestSHA256"] for e in attempts}), 1)
                self.assertEqual([int(e["attempt"]) for e in attempts], list(range(1, len(attempts)+1)))
            for e in retries:
                self.assertEqual(e["successStatus"], "200")
                self.assertLessEqual(timestamp(r["loadStartUTC"]), timestamp(e["observedUTC"]))
                self.assertLess(timestamp(e["observedUTC"]), timestamp(e["successUTC"]))
                self.assertLessEqual(timestamp(e["successUTC"]), timestamp(r["loadEndUTC"]))
                if r["scenario"] == "live429":
                    self.assertEqual((r["maxRU"], e["status"]), ("1000", "429"))
                    self.assertGreater(int(e["retryAfterMs"]), 0)
                    self.assertGreaterEqual(float(e["waitMs"]), int(e["retryAfterMs"]))
                    self.assertRegex(e["activitySHA256"], "^[0-9a-f]{64}$")
                    self.assertNotIn(e["activitySHA256"], responses)
                    responses.add(e["activitySHA256"])
                else:
                    self.assertEqual(r["maxRU"], "10000")
                    self.assertGreater(int(r["rejectedPackets"]), 0)
                    self.assertGreaterEqual(float(r["cutMs"]), 12000)
                    self.assertIn((e["failure"], e["status"]), (("transport", "0"), ("body", "200")))
                    in_cut = timestamp(r["cutUTC"]) <= timestamp(e["observedUTC"]) < timestamp(r["restoredUTC"])
                    self.assertEqual(str(in_cut), e["inCutWindow"])
                    self.assertGreater(timestamp(e["successUTC"]), timestamp(r["restoredUTC"]))
        for source in ("cosmos", "gremlin"):
            query_count = sum(int(m["count"]) for m in rows("monitor.csv") if m["source"] == source
                              and m["operation"] == "Query" and m["status"] == "429")
            self.assertGreaterEqual(query_count, sum(int(r["http429"]) for r in routes if r["source"] == source))
