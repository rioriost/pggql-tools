# SPDX-License-Identifier: MIT
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from evidence import checksum, identity, matrix, save
import geo_control as control
from geo_cosmos import PRIMARY, REPLICA, GeoCut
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
                  after=dict(readers=[REPLICA], writers=[REPLICA], regions={REPLICA: "Succeeded"}))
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
            after = dict(db, writeLocations=[other], readLocations=[other], locations=[other])
            az.side_effect = [db, None, after, after]
            first = control.switch(path, markers)
            self.assertEqual(first, control.switch(path, markers))
            changes = [call.args for call in az.call_args_list if call.args[1] == "offline-region"]
            self.assertEqual(changes, [("cosmosdb", "offline-region", "--region", PRIMARY,
                                       "--subscription", "sub", "-g", group, "-n", "bench")])
