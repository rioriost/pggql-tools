# SPDX-License-Identifier: MIT
"""P0 live Cosmos faults. Only the local controller can change the RU cap."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from evidence import ROOTS, checksum, read, require, save

SITE = Path("/etc/pggql-sim")
CONTAINERS = {"cosmos": "verticesContainer", "gremlin": "gremlinContainer"}
SEED_CAP, READ_CAP = 10000, 1000
CUT_SECONDS = 12


def lower_cap(path, source):
    """Never give the VM management permissions. Safe to repeat after a lost SSH session."""
    from ownership import account, az, existing
    dep = read(path)
    run = os.environ["PRODSIM_RUN_ID"]
    owner = read(path.parent.parent/"owners"/"pod-c.json")
    sub = account()
    group = f"rg-pggql-{run}-pod-c"
    require(run.startswith("drill-") and dep.pop("receiptSHA256") == checksum(dep)
            and dep["subscription"] == sub and dep["mode"] == "azure" and dep["runId"] == run
            and dep["provisioningState"] == "Succeeded" and dep["wave"] == "drill-live"
            and dep["pod"] == owner["tags"]["pod"] == "pod-c" and dep["resourceGroup"] == owner["name"] == group
            and existing(owner, run, sub), "wrong live drill deployment or ownership")
    cosmos = dep["cosmos"]
    name = cosmos[CONTAINERS[source]]
    args = ("--subscription", sub, "-g", group)
    db, = az("cosmosdb", "list", *args)
    require(db["id"].lower() == cosmos["accountId"].lower() and db["name"] == cosmos["accountName"]
            and db["tags"]["runId"] == run and cosmos["observedMaxRU"][name] == SEED_CAP,
            "wrong Cosmos account or starting cap")
    args += ("-a", db["name"], "-d", cosmos["databaseName"], "-n", name)

    def throughput(action, *extra):
        return az("cosmosdb", "sql", "container", "throughput", action, *args, *extra)

    def observed():
        return throughput("show")["resource"]["autoscaleSettings"]["maxThroughput"]

    before = observed()
    require(before in (SEED_CAP, READ_CAP), "unexpected Cosmos cap")
    if before == SEED_CAP:
        throughput("update", "--max-throughput", str(READ_CAP))
    for _ in range(30):
        if observed() == READ_CAP:
            return dict(deployment=checksum(dep), source=source, maxRU=READ_CAP)
        time.sleep(2)
    raise ValueError("Cosmos did not confirm reduced cap")


def nft(*args, **kwargs):
    return subprocess.check_output(["nft", *args], timeout=5, text=True, **kwargs)


class NetworkCut:
    """Only the child has the temporary socket GID. The kernel timeout survives a controller crash."""
    duration = CUT_SECONDS
    ttl = 20
    verdict = "reject with tcp reset"
    destination = ""

    def __init__(self, job, progress):
        self.progress = progress
        self.table = "pggql_" + job.replace("-", "")
        self.gid = 1000000000 + int(job[:7], 16)
        self.start = None
        self.end = None
        self.next_sample = 0

    def poll(self, *_):
        if self.start is not None:
            if self.end is None and time.monotonic() >= self.deadline:
                self.restore()
            return
        if time.monotonic() < self.next_sample:
            return
        self.next_sample = time.monotonic() + 0.1
        committed = self.progress()
        if committed <= 0:
            return
        self.committed = committed
        # Atomic transaction. A timed set makes the rule inert even
        # if the entire service is killed before its finally block runs.
        # A socket may fail before the nft process returns. Bound both
        # transitions and only count errors in the confirmed interval.
        self.install_requested = time.time_ns()
        nft("-f", "-", input=f"""create table inet {self.table}
add set inet {self.table} ports {{ type inet_service; flags timeout; }}
add element inet {self.table} ports {{ 443 timeout {self.ttl}s }}
add chain inet {self.table} outbound {{ type filter hook output priority 0; policy accept; }}
add rule inet {self.table} outbound meta skgid {self.gid} tcp dport @ports {self.destination}counter {self.verdict}
""")
        self.start = time.time_ns()
        self.deadline = time.monotonic() + self.duration

    def restore(self):
        if self.start is None or self.end is not None:
            return
        try:
            data = json.loads(nft("-j", "list", "chain", "inet", self.table, "outbound"))
            self.packets, = [expr["counter"]["packets"] for item in data["nftables"]
                             for expr in item.get("rule", {}).get("expr", []) if "counter" in expr]
        finally:
            self.remove_requested = time.time_ns()
            nft("delete", "table", "inet", self.table)
            self.end = time.time_ns()


@contextmanager
def exercise(directory, rec, progress):
    from azure_fault import authorize, metadata
    dep = read(SITE/"deployment.json")
    scenario, source = rec["scenario"], rec["source"]
    require(dep["wave"] == rec["wave"] and dep["cosmos"]["observedMaxRU"][dep["cosmos"][CONTAINERS[source]]] == SEED_CAP
            and dep["cosmos"]["endpoint"].rstrip("/") ==
            os.environ["PGGQL_COSMOS_ENDPOINT"].rstrip("/")
            and dep["cosmos"]["databaseName"] == os.environ["PGGQL_COSMOS_DATABASE"], "wrong Cosmos endpoint")
    proof = dict(jobId=rec["jobId"], source=source, deployment=dep["receiptSHA256"], maxRU=SEED_CAP)
    require(authorize(dep, metadata(), "sourceVm", scenario, rec["runId"], source, rec["target"],
                      rec["jobId"]) == rec["routeId"], "wrong live route")
    if scenario in ("network", "timeout", "region"):
        if scenario == "network":
            cut = NetworkCut(rec["jobId"], progress)
        else:
            from geo_cosmos import GeoCut
            cut = GeoCut(directory, rec, progress, dep)
        try:
            yield cut
        finally:
            cut.restore()
        require(cut.end is not None, "network cut not triggered")
        proof.update(installRequestedNs=cut.install_requested, startNs=cut.start,
                     removeRequestedNs=cut.remove_requested, endNs=cut.end,
                     committed=cut.committed, packets=cut.packets)
        if scenario != "network":
            cut.complete(proof)
    else:
        require(read(SITE/(source+"-cap.json")) ==
                dict(source=source, deployment=proof["deployment"], maxRU=READ_CAP), "wrong Cosmos cap")
        proof["maxRU"] = READ_CAP
        yield None
    save(directory/"live.json", proof)


def verify_live(rec, proof, pages):
    """Each retry must lead to a complete page for the same cursor in this load."""
    load, = [stage for stage in rec["stages"] if stage["stage"] == "load"]
    require(proof["jobId"] == rec["jobId"] and proof["source"] == rec["source"]
            and re.fullmatch("[a-f0-9]{64}", proof["deployment"]), "wrong live job")
    calls = {}
    throttles, errors = [], []
    for page in pages:
        when = page["observedNs"]
        call = page["call"]
        require(page["synthetic"] is False and call > 0 and re.fullmatch("[a-f0-9]{64}", page["request"])
                and load["startNs"] <= when <= when + page["waitNs"] <= load["endNs"], "invalid page observation")
        previous = calls.get(call)
        if previous:
            require(previous["request"] == page["request"] and previous["waitNs"] > 0
                    and previous["observedNs"] + previous["waitNs"] <= when + 1000000
                    and previous["attempt"] + 1 == page["attempt"], "changed or missing page attempt")
        else:
            require(page["attempt"] == 1, "missing first attempt")
        calls[call] = page
        if page["status"] == 429:
            require(not page["failure"] and re.fullmatch("[a-f0-9]{64}", page["activity"])
                    and page["waitNs"] >= page["retryAfterMs"] * 1000000 > 0, "invalid service throttle")
            throttles.append(page)
        elif rec["scenario"] == "region" and page["status"] in (408, 449, 500, 502, 503, 504):
            require(not page["failure"] and page["waitNs"] > 0, "invalid service retry")
        elif page["failure"] in ("transport", "body"):
            require(page["waitNs"] > 0 and page["status"] == (0 if page["failure"] == "transport" else 200),
                    "invalid network failure")
            errors.append(when)
        else:
            require(page["status"] == 200 and not page["failure"] and page["waitNs"] == 0,
                    "unexpected page response")
    require(calls and all(p["waitNs"] == 0 for p in calls.values()), "unrecovered page")
    if rec["scenario"] in ("timeout", "region"):
        from geo_cosmos import verify_geo
        verify_geo(rec, proof, pages, calls, load)
    elif rec["scenario"] == "network":
        start, end = proof["startNs"], proof["endNs"]
        # The first Azure trial recorded command completions only.
        install, remove = start, end
        if "installRequestedNs" in proof or "removeRequestedNs" in proof:
            install, remove = proof["installRequestedNs"], proof["removeRequestedNs"]
        blocked = [t for t in errors if start <= t < remove]
        require(proof["maxRU"] == SEED_CAP and proof["packets"] > 0
                and 0 < proof["committed"] < ROOTS["p0"]["rows"]
                and load["startNs"] < install <= start < remove <= end < load["endNs"]
                and CUT_SECONDS * 10**9 <= remove - start and end - install < 20 * 10**9
                and len(blocked) >= 2 and min(blocked) + 10**9 < max(blocked)
                and all(calls[p["call"]]["observedNs"] >= end for p in pages
                        if p["failure"] and start <= p["observedNs"] < remove), "network cut not demonstrated")
    else:
        require(rec["scenario"] == "live429" and proof["maxRU"] == READ_CAP and throttles,
                "real HTTP 429 not observed")


if __name__ == "__main__":
    print(json.dumps(lower_cap(Path(sys.argv[1]), sys.argv[2])))
