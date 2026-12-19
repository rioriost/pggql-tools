# SPDX-License-Identifier: MIT
import csv
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from deployment import resolve
from evidence import ROOTS, checksum, identity, matrix, read, save
import geo_control as control
from geo_cosmos import PRIMARY, REPLICA, GeoCut, ready, switched
from live_cosmos import verify_live

S = 10**9
RUN = "drill-geo-test"


class GeoTest(unittest.TestCase):
    def setUp(self):
        self.rec = dict(source="cosmos", scenario="timeout", jobId="test", startNs=S,
                        stages=[dict(stage="load", startNs=3*S, endNs=400*S)])
        self.proof = dict(jobId="test", source="cosmos", deployment="a"*64, method="drop",
                          installRequestedNs=9*S, startNs=10*S, removeRequestedNs=340*S,
                          endNs=341*S, committed=2500, packets=20, maxRU=10000)
        page = dict(call=1, request="b"*64, synthetic=False, attempt=1, status=200,
                    waitNs=0, failure="", timeout=False, startedNs=4*S, observedNs=5*S, peer="old")
        self.pages = [page, dict(page, call=2, startedNs=11*S, observedNs=311*S,
                                 timeout=True, failure="body", waitNs=S),
                      dict(page, call=2, attempt=2, startedNs=342*S, observedNs=345*S)]

    def test_deployment_rejects_an_unusable_geo_drill(self):
        base = read(Path(__file__).resolve().parent.parent/"infra/parameters/pod-c-westus2.json")
        params = dict(wave="drill-geo", runId=RUN, allowedAdminCidr="192.0.2.1/32", deployCosmos="true")
        self.assertEqual(resolve(base, params)["cosmosMaxAutoscaleThroughput"], 10000)
        for override in (dict(runId="drill-other"), dict(location=REPLICA), dict(podName="pod-a"),
                         dict(cosmosMaxAutoscaleThroughput=1000), dict(deployCosmos="false")):
            with self.assertRaises(ValueError):
                resolve(base, dict(params, **override))

    def test_real_timeout_required(self):
        verify_live(self.rec, self.proof, self.pages)
        for bad in (dict(timeout=False), dict(startedNs=310*S), dict(synthetic=True),
                    dict(request="c"*64), dict(startedNs=312*S)):
            with self.assertRaises(ValueError):
                verify_live(self.rec, self.proof, [self.pages[0], dict(self.pages[1], **bad), self.pages[2]])
        with self.assertRaises(ValueError):
            verify_live(self.rec, dict(self.proof, removeRequestedNs=339*S), self.pages)
        with self.assertRaises(ValueError):
            verify_live(self.rec, self.proof, self.pages[:-1])

    def test_old_gateway_or_planned_move_is_not_recovery(self):
        self.rec["scenario"] = "region"
        tr = dict(action="offline-region", oldOffline=True, deployment="a"*64, to=REPLICA,
                  requestedNs=320*S, confirmedNs=345*S,
                  before=dict(state="Succeeded", readers=[PRIMARY, REPLICA], writers=[PRIMARY],
                              regions={PRIMARY: "Succeeded", REPLICA: "Succeeded"}),
                  after=dict(state="Succeeded", readers=[REPLICA], writers=[REPLICA],
                             regions={PRIMARY: "Offline", REPLICA: "Succeeded"}))
        tr["from"] = PRIMARY
        self.proof.update(method="offline-region", transition=tr, primaryPeers=["old"],
                          replicaPeers=["new"], removeRequestedNs=350*S, endNs=351*S,
                          replica=dict(jobId="test", region=REPLICA, nodes=100000, edges=358000, observedNs=2*S))
        with self.assertRaises(ValueError):
            verify_live(self.rec, self.proof, self.pages)
        self.pages[-1]["peer"] = "new"
        verify_live(self.rec, self.proof, self.pages)
        tr["after"]["readers"].append(PRIMARY)
        tr["after"]["regions"][PRIMARY] = "Succeeded"
        with self.assertRaises(ValueError):
            verify_live(self.rec, self.proof, self.pages)

    def test_offline_region_may_remain_in_read_locations(self):
        topology = dict(state="Succeeded", readers=[PRIMARY, REPLICA], writers=[REPLICA],
                        regions={PRIMARY: "Offline", REPLICA: "Succeeded"})
        self.assertTrue(switched(topology))
        for status in ("Updating", "Succeeded"):
            topology["regions"][PRIMARY] = status
            self.assertFalse(switched(topology))
        topology["readers"] = [REPLICA]
        self.assertFalse(switched(topology))

    def test_scoped_rule_and_expiry(self):
        with patch("live_cosmos.nft") as nft:
            cut = GeoCut(None, dict(jobId=identity(RUN, "drill-geo", "one")[0], scenario="timeout"),
                         lambda: 50000, {})
            cut.poll()
            rule = nft.call_args.kwargs["input"]
            self.assertIn(f"meta skgid {cut.gid} tcp dport @ports counter drop", rule)
            self.assertIn("443 timeout 390s", rule)
            self.assertNotIn("reset", rule)

    @patch.dict(os.environ, PRODSIM_RUN_ID=RUN)
    @patch("geo_control.account", return_value="sub")
    @patch("geo_control.existing", return_value=True)
    @patch("geo_control.az")
    def test_only_owned_ready_jobs_and_once(self, az, existing, account):
        self.assertEqual(len(set(matrix("drill-geo"))), 8)
        tags = dict(runId=RUN, wave="drill-geo", project="pggql-tools", pod="pod-c",
                    purpose="production-simulation", autoDelete="true")
        markers = {n: dict(jobId=identity(RUN, "drill-geo", n)[0], committed=10000, observedNs=time.time_ns())
                   for n in control.ROUTES}
        west, other = [dict(locationName=region, provisioningState="Succeeded")
                       for region in ("West US 2", "West US 3")]
        db = dict(name="bench", id="account", tags=tags, enableAutomaticFailover=False,
                  enableMultipleWriteLocations=False, provisioningState="Succeeded",
                  writeLocations=[west], locations=[west, other], readLocations=[west, other])
        group = "rg-pggql-"+RUN+"-pod-c"
        dep = dict(runId=RUN, wave="drill-geo", subscription="sub", resourceGroup=group,
                   mode="azure", pod="pod-c", provisioningState="Succeeded", parameters=dict(location=PRIMARY),
                   cosmos=dict(accountName="bench", accountId="account", verticesContainer="v",
                               gremlinContainer="g", observedMaxRU=dict(v=10000, g=10000)))
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/"drill-geo"/"pod-c-deployment.json"
            path.parent.mkdir()
            (Path(root)/"owners").mkdir()
            save(Path(root)/"owners"/"pod-c.json", dict(name=group, tags=tags))
            save(path, dict(dep, receiptSHA256=checksum(dep)))
            key = next(iter(markers))
            for bad in ({}, {**markers, key: dict(markers[key], jobId="unrelated")}):
                with self.assertRaises(ValueError):
                    control.switch(path, bad)
            existing.return_value = False
            with self.assertRaises(ValueError):
                control.switch(path, markers)
            az.assert_not_called()
            existing.return_value = True
            az.return_value = dict(db, tags=dict(tags, runId="other"))
            with self.assertRaises(ValueError):
                control.switch(path, markers)
            after = dict(db, writeLocations=[other], readLocations=[west, other],
                         locations=[dict(west, provisioningState="Offline"), other])
            az.side_effect = [db, None, after, after]
            first = control.switch(path, markers)
            self.assertEqual(first, control.switch(path, markers))
            changes = [call.args for call in az.call_args_list if call.args[1] == "offline-region"]
            self.assertEqual(changes, [("cosmosdb", "offline-region", "--region", PRIMARY,
                                       "--subscription", "sub", "-g", group, "-n", "bench")])


class PublishedGeoTrials(unittest.TestCase):
    folder = Path(__file__).resolve().parent.parent/"results"/"azure-p0-cosmos-geo-20261219"

    def rows(self, name):
        with (self.folder/name).open(newline="") as f:
            return list(csv.DictReader(f))

    def test_geo_recovery_and_connection_recheck(self):
        tr = read(self.folder/"transition.json")
        self.assertTrue(ready(tr["before"]) and switched(tr["after"]))
        self.assertEqual((tr["from"], tr["to"], tr["action"]), (PRIMARY, REPLICA, "offline-region"))
        self.assertEqual(tr["after"]["regions"][PRIMARY], "Offline")
        receipts = set()
        original = {}
        for recheck in (False, True):
            routes = self.rows("recheck.csv" if recheck else "routes.csv")
            events = self.rows("recheck-retries.csv" if recheck else "retries.csv")
            self.assertCountEqual([r["route"] for r in routes],
                                  [n for n in matrix("drill-geo") if not recheck or n.endswith("-timeout")])
            self.assertEqual({r["route"] for r in routes}, {e["route"] for e in events})
            for r in routes:
                key = r["route"]
                self.assertNotIn(r["receiptSHA256"], receipts)
                receipts.add(r["receiptSHA256"])
                self.assertEqual(r["status"], "PASS")
                self.assertEqual((r["written"], r["replayed"], r["verified"], r["leaves"]),
                                 ("458000", "0", "458000", "18"))
                self.assertEqual(r["rangeRoot"], ROOTS["p0"]["gremlin" if r["source"] == "gremlin" else "range"])
                self.assertGreater(int(r["blockedPackets"]), 0)
                self.assertTrue(0 < int(r["committedAtCut"]) < 458000)
                retries = [e for e in events if e["route"] == key]
                failed = [e for e in retries if e["inCutWindow"] == "True" and e["failure"]]
                self.assertTrue(failed)
                self.assertEqual(len(failed), int(r["inCutFailures"]))
                self.assertEqual(sum(e["timeout"] == "True" for e in failed), int(r["timeoutsInCut"]))
                pages = {e["page"] for e in retries}
                self.assertEqual(len(pages), int(r["retriedPages"]))
                for page in pages:
                    attempts = [e for e in retries if e["page"] == page]
                    self.assertEqual(len({e["requestSHA256"] for e in attempts}), 1)
                    self.assertEqual([int(e["attempt"]) for e in attempts], list(range(1, len(attempts)+1)))
                    for e in attempts:
                        self.assertEqual(e["successStatus"], "200")
                        self.assertTrue(r["loadStartUTC"] <= e["startUTC"] <= e["observedUTC"]
                                        <= e["successUTC"] <= r["loadEndUTC"])
                if r["scenario"] == "region":
                    self.assertEqual(r["offlineRequestedUTC"], tr["requestedUTC"])
                    self.assertEqual(r["offlineConfirmedUTC"], tr["confirmedUTC"])
                    self.assertTrue(any(e["observedUTC"] < tr["requestedUTC"] < e["successUTC"]
                                        and e["successRegion"] == REPLICA for e in failed))
                    self.assertEqual(int(r["originalPages"])+int(r["replicaPages"]), int(r["totalPages"]))
                    continue
                self.assertGreaterEqual(float(r["cutMs"]), 330000)
                self.assertTrue(any(e["timeout"] == "True" and float(e["elapsedMs"]) > 25000 for e in failed))
                self.assertTrue(all(e["successUTC"] >= r["removedUTC"] for e in failed))
                late = [e for e in retries if e["timeout"] == "True" and e["startUTC"] >= r["removedUTC"]]
                self.assertEqual(len(late), int(r["postCutTimeouts"]))
                self.assertAlmostEqual(sum(float(e["elapsedMs"]) for e in late), float(r["postCutLostMs"]), delta=0.01)
                if recheck:
                    self.assertNotEqual(original[key]["revision"], r["revision"])
                    self.assertEqual(late, [])
                else:
                    original[key] = r
        self.assertTrue(any(int(r["postCutTimeouts"]) for r in original.values()))
        monitor = self.rows("monitor.csv")
        self.assertEqual({(r["container"], r["region"]) for r in monitor if int(r["count"]) > 0},
                         {(c, region) for c in ("nosql_graph", "gremlin_graph") for region in ("West US 2", "West US 3")})
