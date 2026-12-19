# SPDX-License-Identifier: MIT
"""Run the account operation on the controller, never on the loader VM."""
import json
import os
from pathlib import Path
import sys
import time

from evidence import ROOTS, checksum, identity, matrix, read, require, save
from geo_cosmos import PRIMARY, REPLICA, ready, switched
from live_cosmos import CONTAINERS, SEED_CAP, SITE
from ownership import account, az, existing

WAVE = "drill-geo"
ROUTES = {name for name in matrix(WAVE) if name.endswith("-region")}


def validate_jobs(run, markers):
    require(len(ROUTES) == 4 and markers.keys() == ROUTES, "missing regional jobs")
    for name, marker in markers.items():
        require(marker["jobId"] == identity(run, WAVE, name)[0]
                and 0 < marker["committed"] < ROOTS["p0"]["rows"], "wrong or inactive job")


def region(loc):
    return loc["locationName"].lower().replace(" ", "")


def switch(path, markers):
    root = path.parent.parent
    run = os.environ["PRODSIM_RUN_ID"]
    validate_jobs(run, markers)
    dep, owner = read(path), read(root/"owners"/"pod-c.json")
    sub, group = account(), f"rg-pggql-{run}-pod-c"
    require(run.startswith("drill-geo-") and dep.pop("receiptSHA256") == checksum(dep)
            and dep["subscription"] == sub and dep["mode"] == "azure" and dep["runId"] == run
            and dep["provisioningState"] == "Succeeded" and dep["wave"] == WAVE
            and dep["parameters"]["location"] == PRIMARY
            and dep["pod"] == owner["tags"]["pod"] == "pod-c" and dep["resourceGroup"] == owner["name"] == group
            and existing(owner, run, sub), "wrong geo drill deployment or ownership")
    cosmos = dep["cosmos"]
    caps = {cosmos[key]: SEED_CAP for key in CONTAINERS.values()}
    require(len(caps) == 2 and cosmos["observedMaxRU"] == caps, "wrong drill containers")
    args = ("--subscription", sub, "-g", group, "-n", cosmos["accountName"])

    def topology():
        db = az("cosmosdb", "show", *args)
        tags = db["tags"]
        require(db["id"].lower() == cosmos["accountId"].lower() and db["name"] == cosmos["accountName"]
                and all(tags[k] == v for k, v in dict(runId=run, wave=WAVE, project="pggql-tools",
                        purpose="production-simulation", pod="pod-c", autoDelete="true").items())
                and db["enableMultipleWriteLocations"] is False and db["enableAutomaticFailover"] is False,
                "wrong Cosmos drill account")
        return dict(state=db["provisioningState"], writers=list(map(region, db["writeLocations"])),
                    readers=sorted(map(region, db["readLocations"])),
                    regions={region(r): r["provisioningState"] for r in db["locations"]})

    intent = dict(deployment=checksum(dep), action="offline-region", to=REPLICA,
                  markers=checksum(markers), **{"from": PRIMARY})
    request, result = root/"geo-request.json", root/"geo-switch.json"
    before = topology()
    if not request.exists():
        require(ready(before),
                "both regions must be ready with the original writer")
        now = time.time_ns()
        require(all(0 < now-m["observedNs"] < 180*10**9 for m in markers.values()), "stale job markers")
        # Exclusive publication before issuing the operation. Reattachment only observes it.
        save(request, dict(intent, requestedNs=now, before=before))
        az("cosmosdb", "offline-region", "--region", PRIMARY, *args)
    doc = read(request)
    require(all(doc[k] == v for k, v in intent.items()), "unrelated request")
    if result.exists():
        recorded = read(result)
        require(all(recorded[k] == v for k, v in doc.items()), "unrelated result")
        return recorded
    deadline = time.monotonic()+420
    while True:
        after = topology()
        if switched(after):
            proof = dict(doc, confirmedNs=time.time_ns(), after=after, oldOffline=True)
            save(result, proof)
            return proof
        require(time.monotonic() < deadline, "Azure did not confirm the region outage")
        time.sleep(5)


if __name__ == "__main__":
    if sys.argv[1:] == ["markers"]:
        print(json.dumps({name: read(SITE/(name+".ready")) for name in ROUTES}))
    else:
        require(len(sys.argv) == 3 and sys.argv[2] == "--allow-cosmos-failover", "missing failover opt-in")
        print(json.dumps(switch(Path(sys.argv[1]), json.load(sys.stdin))))
