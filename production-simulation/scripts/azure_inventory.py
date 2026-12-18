#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Supplement an immutable deployment receipt with live Azure disk inventory."""
import os
import sys
import time
from pathlib import Path

from evidence import WAVES, wave_pods, checksum, read, require, save
from ownership import account, az, existing


def inventory(wave, pod):
    run = os.environ["PRODSIM_RUN_ID"]
    root = Path(os.environ["RESULTS_ROOT"]) / "runs" / run
    owner = read(root / "owners" / (pod + ".json"))
    dep = read(root / wave / (pod + "-deployment.json"))
    sub = account()
    sig = dep.pop("receiptSHA256")
    require((dep["subscription"], dep["runId"], dep["pod"], dep["wave"], sig) ==
            (sub, run, pod, wave, checksum(dep)) and dep["resourceGroup"] == owner["name"]
            and existing(owner, run, sub), "wrong deployment")
    disks = az("disk", "list", "--subscription", sub, "--resource-group", owner["name"])
    rows = []
    for raw in disks:
        d = {k.lower(): v for k, v in raw.items()}
        if d["sku"]["name"] != "PremiumV2_LRS":
            continue
        require(d["diskstate"] == "Attached" and d["tags"]["runId"] == run, "disk not attached to run")
        rows.append(dict(id=d["id"], vm=d["managedby"], sizeGiB=d["disksizegb"],
                         iops=d["diskiopsreadwrite"], mbps=d["diskmbpsreadwrite"]))
    require(len(rows) == 3, "incomplete Azure disk inventory")
    doc = dict(runId=run, wave=wave, pod=pod, deploymentSHA256=sig, measuredNs=time.time_ns(), disks=rows)
    doc["receiptSHA256"] = checksum(doc)
    save(root / wave / (pod + "-inventory.json"), doc)


if __name__ == "__main__":
    wave, pod = sys.argv[1:]
    require(wave in WAVES and wave != "wave0" and pod in wave_pods(wave), "invalid wave/pod")
    inventory(wave, pod)
