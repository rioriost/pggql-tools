# SPDX-License-Identifier: MIT
"""A single ARM parameter set for the preview, validation, deployment and inventory checks."""
from collections import Counter
import datetime
import re
import ipaddress
import json
from pathlib import Path
import sys

from evidence import DRILLS, RECOVERY, read, require
from ownership import account, az, existing

ROLES = ("sourceVm", "targetPg18Vm", "targetPg19Vm")
LIMITS = {"dataDiskSizeGiB": (32, 65536), "dataDiskIops": (3000, 80000),
          "dataDiskMbps": (125, 1200), "cosmosMaxAutoscaleThroughput": (1000, 1000000)}


def resolve(base, overrides):
    p = {k: entry["value"] for k, entry in base["parameters"].items()}
    p.setdefault("availabilityZone", "1")
    if overrides["wave"] in ("wave3", "wave4"):
        p2 = overrides["wave"] == "wave3"
        p.update({role + "Sku": "Standard_E16bs_v5" for role in ROLES})
        p.update(dataDiskSizeGiB=2048 if p2 else 4096, dataDiskIops=20000 if p2 else 40000,
                 dataDiskMbps=750 if p2 else 1000, cosmosMaxAutoscaleThroughput=100000)
    if overrides["wave"] in ("drill-a", "drill-c", "drill-live", "drill-geo"):
        p.update({role + "Sku": "Standard_E8ds_v5" for role in ROLES})
        p.update(dataDiskSizeGiB=256, dataDiskIops=6000, dataDiskMbps=300,
                 cosmosMaxAutoscaleThroughput=10000, cosmosCapacityMode="Provisioned")
    for key, value in overrides.items():
        if key in LIMITS:
            value = int(value)
        if key == "deployCosmos":
            require(value in ("true", "false"), "invalid deployCosmos")
            value = value == "true"
        p[key] = value
    for key, (low, high) in LIMITS.items():
        require(low <= p[key] <= high, f"{key} outside Bicep limits")
    require(p["cosmosCapacityMode"] in ("Serverless", "Provisioned"), "invalid Cosmos mode")
    require(ipaddress.IPv4Network(p["allowedAdminCidr"]).prefixlen == 32, "use a single administrator IPv4 /32")
    if p["wave"] in RECOVERY:
        require(p["deployCosmos"] == (p["podName"] == "pod-c")
                and (not p["deployCosmos"] or p["cosmosCapacityMode"] == "Provisioned"),
                "recovery waves require autoscale on pod-c only")
    if p["wave"] == "drill-geo":
        require(p["location"] == "westus2" and p["runId"].startswith("drill-geo-"),
                "geo drill requires West US 2 and a dedicated drill-geo- run ID")
    if p["wave"] in ("drill-live", "drill-geo"):
        from live_cosmos import SEED_CAP
        require(p["cosmosMaxAutoscaleThroughput"] == SEED_CAP, "live drill requires its original seed cap")
    if p["wave"] in DRILLS:
        require(p["podName"] == DRILLS[p["wave"]] and p["runId"].startswith("drill-"),
                "wrong drill pod or run ID")
    return p


def parameters(path):
    return {k: entry["value"] for k, entry in read(Path(path))["parameters"].items()}


def public(p):
    return {k: v for k, v in p.items() if k != "sshPublicKey"}


def check_quota(p, subscription):
    common = ("--location", p["location"], "--subscription", subscription)
    required = Counter()
    for size, count in Counter(p[r+"Sku"] for r in ROLES).items():
        skus = az("vm", "list-skus", *common, "--resource-type", "virtualMachines", "--size", size, "--all")
        sku, = [item for item in skus if item["name"] == size]
        zone = p["availabilityZone"]
        require(any(zone in z.get("zones", []) for z in sku["locationInfo"]), "VM not offered in zone")
        for r in sku["restrictions"]:
            require(r["type"] == "Zone" and zone not in r["restrictionInfo"]["zones"], "restricted VM SKU")
        cores = int(next(c["value"] for c in sku["capabilities"] if c["name"] == "vCPUs")) * count
        required[sku["family"].lower()] += cores
        required["cores"] += cores
    usage = az("vm", "list-usage", *common)
    remaining = {u["name"]["value"].lower(): int(u["limit"]) - int(u["currentValue"]) for u in usage}
    for name, n in required.items():
        require(remaining.get(name, -1) >= n, f"insufficient or unknown {name} quota, need {n}")


def verify_inventory(dep, p):
    for role in ROLES:
        vm = dep[role]
        vm_id, disk_id = (vm[k].lower() for k in ("vmId", "dataDiskId"))
        host, = [v for v in dep["vms"] if v["id"].lower() == vm_id]
        disk, = [d for d in dep["disks"] if d["id"].lower() == disk_id]
        require(host["size"] == p[role+"Sku"] and host["zones"] == disk["zones"] == [p["availabilityZone"]]
                and len(host["data"]) == 1 and host["data"][0]["lun"] == 0
                and host["data"][0]["id"].lower() == disk_id and disk["vm"].lower() == vm_id
                and disk["sku"] == "PremiumV2_LRS"
                and (disk["sizeGiB"], disk["iops"], disk["mbps"]) ==
                (p["dataDiskSizeGiB"], p["dataDiskIops"], p["dataDiskMbps"]), "inventory mismatch for "+role)
    cosmos = dep["cosmos"]
    require(cosmos["deployed"] == p["deployCosmos"], "Cosmos deployment mismatch")
    if p["deployCosmos"] and p["cosmosCapacityMode"] == "Provisioned":
        names = {cosmos[k+"Container"] for k in ("vertices", "edges", "gremlin")}
        require(len(names) == 2 and all(names) and cosmos["observedMaxRU"] ==
                dict.fromkeys(names, p["cosmosMaxAutoscaleThroughput"]), "container autoscale mismatch")


def recovered_timing(doc, owner, name, params, subscription, group):
    """Accept only the original successful deployment in this run's still-owned group."""
    props = doc["properties"]
    expected = owner["id"] + "/providers/Microsoft.Resources/deployments/" + name
    require(owner["name"] == group and owner["tags"]["pod"] == params["podName"]
            and doc["id"].lower() == expected.lower() and doc["name"] == name
            and props["provisioningState"] == "Succeeded" and
            all(props["parameters"][k]["value"] == v for k, v in params.items()),
            "unexpected deployment or changed parameters")
    require(existing(owner, params["runId"], subscription), "deployment owner mismatch")
    end = datetime.datetime.fromisoformat(props["timestamp"].replace("Z", "+00:00"))
    match = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?", props["duration"])
    require(match and end.tzinfo, "invalid ARM deployment time")
    h, m, seconds = match.groups("0")
    elapsed = datetime.timedelta(hours=int(h), minutes=int(m), seconds=float(seconds))
    require(elapsed.total_seconds() > 0, "invalid ARM deployment duration")
    return dict(startedAt=(end-elapsed).isoformat(), completedAt=end.isoformat(),
                durationMs=round(elapsed.total_seconds()*1000), timingSource="ARM")


def observe(dep, path):
    p = public(parameters(path))
    dep["parameters"] = p
    cosmos = dep["cosmos"]
    if cosmos["deployed"] and p["cosmosCapacityMode"] == "Provisioned":
        cosmos["observedMaxRU"] = {}
        for name in sorted({cosmos[k+"Container"] for k in ("vertices", "edges", "gremlin")}):
            info = az("cosmosdb", "sql", "container", "throughput", "show", "--subscription", dep["subscription"],
                      "-g", dep["resourceGroup"], "-a", cosmos["accountName"], "-d", cosmos["databaseName"], "-n", name)
            cosmos["observedMaxRU"][name] = info["resource"]["autoscaleSettings"]["maxThroughput"]
    if dep["wave"] in ("drill-a", "drill-c", "drill-live", "drill-geo"):
        network = dep["network"]
        attrs = az("network", "bastion", "show", "--subscription", dep["subscription"],
                   "-g", dep["resourceGroup"], "-n", "bastion-" + dep["wave"])
        require(attrs["id"].lower() == network["bastionId"].lower() and attrs["enableTunneling"] is True
                and attrs["sku"]["name"] == "Standard" and attrs["provisioningState"] == "Succeeded"
                and attrs["tags"]["runId"] == p["runId"], "Bastion deployment mismatch")
    verify_inventory(dep, p)


if __name__ == "__main__":
    base, output, mode = sys.argv[1:4]
    p = resolve(read(Path(base)), dict(k.split("=", 1) for k in sys.argv[4:]))
    if mode == "false":
        require("OverrideWithOperator" not in p["sshPublicKey"] and p["allowedAdminCidr"] != "203.0.113.10/32",
                "supply an SSH public key and administrator IP")
        print(account())
    Path(output).write_text(json.dumps({"parameters": {k: {"value": v} for k, v in p.items()}}))
