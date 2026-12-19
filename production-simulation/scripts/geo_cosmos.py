# SPDX-License-Identifier: MIT
"""Two-region Cosmos recovery on the disposable P0 account."""
import ipaddress
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlsplit

from evidence import ROOTS, read, require, save, sha
from live_cosmos import NetworkCut, SITE, SEED_CAP

PRIMARY, REPLICA = "westus2", "westus3"
DROP_SECONDS = 330


def addresses(host):
    ips = sorted({str(ipaddress.IPv4Address(addr[0])) for *_, addr in
                  socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM)})
    require(ips, "no Cosmos IPv4 address")
    return ips


def hosts(dep):
    cosmos = dep["cosmos"]
    account = cosmos["accountName"]
    host = urlsplit(cosmos["endpoint"]).hostname
    require(host == account+".documents.azure.com", "wrong Cosmos endpoint")
    return host, *(account+"-"+region+".documents.azure.com" for region in (PRIMARY, REPLICA))


def verify_replica(cli, cfg, directory, env, rec):
    """Use the same frozen source and expected graph, but inspect the replica explicitly."""
    dep = read(SITE/"deployment.json")
    _, _, host = hosts(dep)
    endpoint = "https://"+host+":443/"
    replica_env = dict(env, PGGQL_SOURCE_COSMOS_ENDPOINT=endpoint, PGGQL_COSMOS_ENDPOINT=endpoint)
    replica_env.pop("PGGQL_COSMOS_RU_LOG", None)
    with tempfile.TemporaryDirectory() as tmp:
        raw = subprocess.check_output([cli, "plan", "--config", str(cfg), "--out", str(Path(tmp)/"plan.json")],
                                      env=replica_env, timeout=180)
    info = json.loads(raw)
    require(info["targetGraph"] == rec["targetGraph"] and info["command"] == "plan" and
            (info["estimatedNodes"], info["estimatedEdges"]) == (100000, 358000),
            "replica not ready for P0")
    save(directory/"replica.json", dict(jobId=rec["jobId"], region=REPLICA, observedNs=time.time_ns(),
                                        nodes=info["estimatedNodes"], edges=info["estimatedEdges"]))


class GeoCut(NetworkCut):
    def __init__(self, directory, rec, progress, dep):
        super().__init__(rec["jobId"], progress)
        self.directory, self.rec = directory, rec
        self.region = rec["scenario"] == "region"
        self.signaled = False
        if self.region:
            host, primary, secondary = hosts(dep)
            self.old = addresses(primary)
            self.new = addresses(secondary)
            require(set(self.old).isdisjoint(self.new) and set(addresses(host)) <= set(self.old),
                    "global Cosmos endpoint not on original primary")
            # Force reconnection away from the original gateway. Never block
            # any address of the second region or change account DNS locally.
            self.destination = "ip daddr { " + ", ".join(self.old) + " } "
            self.duration, self.ttl = 480, 540
        else:
            self.duration, self.ttl = DROP_SECONDS, DROP_SECONDS + 60
            self.verdict = "drop"

    def poll(self, *args):
        super().poll(*args)
        if self.region and self.start and not self.signaled:
            if time.monotonic() < self.next_sample:
                return
            self.next_sample = time.monotonic() + 0.25
            # Don't request failover until all jobs have replicated input,
            # committed rows and a failed read against the old gateway.
            with (self.directory/"pages.jsonl").open() as log:
                failed = any(p["failure"] and p["observedNs"] >= self.start
                             for p in (json.loads(line) for line in log if line.endswith("\n")))
            if failed:
                save(SITE/(self.rec["routeId"]+".ready"), dict(jobId=self.rec["jobId"],
                     committed=self.committed, observedNs=time.time_ns()))
                self.signaled = True

    def complete(self, proof):
        if not self.region:
            proof["method"] = "drop"
            return
        require(self.signaled, "no regional read failure")
        path = SITE/"geo-switch.json"
        deadline = time.monotonic() + 600
        while not path.exists():
            require(time.monotonic() < deadline, "missing controller confirmation")
            time.sleep(2)
        proof.update(method="offline-region", transition=read(path),
                     primaryPeers=[sha(ip.encode()) for ip in self.old],
                     replicaPeers=[sha(ip.encode()) for ip in self.new],
                     replica=read(self.directory/"replica.json"))


def ready(state):
    return state == dict(state="Succeeded", writers=[PRIMARY], readers=[PRIMARY, REPLICA],
                         regions={PRIMARY: "Succeeded", REPLICA: "Succeeded"})


def switched(state):
    # Azure can retain the offline location in readLocations.
    return (state["state"] == "Succeeded" and state["writers"] == [REPLICA]
            and REPLICA in state["readers"] and state["regions"].get(REPLICA) == "Succeeded"
            and state["regions"].get(PRIMARY) in ("Offline", "RegionOffline"))


def verify_geo(rec, proof, pages, calls, load):
    start, stop = proof["startNs"], proof["removeRequestedNs"]
    region = rec["scenario"] == "region"
    require(proof["maxRU"] == SEED_CAP and proof["packets"] > 0 and
            0 < proof["committed"] < ROOTS["p0"]["rows"] and
            load["startNs"] < proof["installRequestedNs"] <= start < stop <= proof["endNs"]
            and all(load["startNs"] <= p["startedNs"] <= p["observedNs"] for p in pages),
            "invalid cut boundaries")
    errors = [p for p in pages if p["failure"] and start <= p["observedNs"] < stop]
    require(errors, "no failure in confirmed outage window")
    if not region:
        require(proof["method"] == "drop" and stop-start >= DROP_SECONDS*10**9
                and proof["endNs"]-proof["installRequestedNs"] < (DROP_SECONDS+60)*10**9
                and proof["endNs"] < load["endNs"] and
                any(p["timeout"] is True and p["observedNs"]-p["startedNs"] >= 25*10**9 for p in errors)
                and all(calls[p["call"]]["observedNs"] >= proof["endNs"] for p in errors),
                "no long timeout or retry after restoration")
        return
    replica = proof["replica"]
    tr = proof["transition"]
    old, new = set(proof["primaryPeers"]), set(proof["replicaPeers"])
    require(proof["method"] == "offline-region" and old and new and old.isdisjoint(new)
            and replica["jobId"] == rec["jobId"] and replica["region"] == REPLICA
            and (replica["nodes"], replica["edges"]) == (100000, 358000)
            and rec["startNs"] < replica["observedNs"] < load["startNs"], "replica proof")
    require(tr["deployment"] == proof["deployment"] and tr["from"] == PRIMARY and tr["to"] == REPLICA
            and tr["action"] == "offline-region" and tr["oldOffline"] is True
            and ready(tr["before"]) and switched(tr["after"])
            and start < tr["requestedNs"] < load["endNs"] and tr["requestedNs"] < tr["confirmedNs"]
            and stop-start < 480*10**9 and proof["endNs"]-proof["installRequestedNs"] < 540*10**9,
            "wrong or unconfirmed failover")
    require(any(p["peer"] in old and p["observedNs"] < start for p in calls.values())
            and any(p["observedNs"] <= tr["requestedNs"] and calls[p["call"]]["peer"] in new
                    and tr["requestedNs"] <= calls[p["call"]]["observedNs"] < stop for p in errors)
            and max(calls.values(), key=lambda p: p["observedNs"])["peer"] in new,
            "same page did not recover on the new gateway")


def verify_transition(folder, rows):
    group = [r for r in rows if r["routeId"].endswith("-region")]
    require(len(group) == 4 and all(row["targetExecution"] == ("parallel" if row in group else "solo")
                                   for row in rows), "wrong geo drill overlap")
    proofs = [read(folder/r["routeId"]/"live.json") for r in group]
    request = read(folder.parent/"geo-request.json")
    result = read(folder.parent/"geo-switch.json")
    require(all(request[k] == result[k] for k in
                ("deployment", "action", "from", "to", "before", "requestedNs", "markers"))
            and all(p["transition"] == result for p in proofs), "inconsistent regional transition")
    require(all(read(folder/r["routeId"]/"replica.json") == p["replica"] for r, p in zip(group, proofs)),
            "inconsistent replica check")
