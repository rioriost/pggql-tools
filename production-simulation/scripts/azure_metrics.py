#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Measure source/loader VM data disk and route processes, without Azure credentials."""
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import sys
import time


def disk_sample():
    if not os.path.ismount("/data"):
        raise ValueError("expected /data to be a dedicated mount")
    dev = os.stat("/data").st_dev
    device = f"{os.major(dev)}:{os.minor(dev)}"
    counters = Path("/sys/dev/block", device, "stat").read_text().split()
    return dict(device=device, readOps=int(counters[0]), writeOps=int(counters[4]),
                tickNs=time.monotonic_ns(), bootId=Path("/proc/sys/kernel/random/boot_id").read_text().strip())


def summarize(rec, directory):
    ops = elapsed = 0
    stages = rec["stages"]
    for s in stages:
        a, b = s["diskStart"], s["diskEnd"]
        if (not a["bootId"] or (a["device"], a["bootId"]) != (b["device"], b["bootId"])
                or b["tickNs"] <= a["tickNs"] or b["tickNs"]-a["tickNs"] > s["durationNs"]+100000000):
            raise ValueError("discontinuous disk samples")
        for k in ("readOps", "writeOps"):
            if not 0 <= a[k] <= b[k]:
                raise ValueError("counter reset")
            ops += b[k] - a[k]
        elapsed += b["tickNs"] - a["tickNs"]
    metrics = {k: rec[k] for k in ("runId", "jobId", "source", "target", "startNs", "endNs")}
    metrics.update(driver="azure-linux-v1", diskScope="loader VM /data, shared, active stage windows",
                   diskIOPS=ops * 1e9 / elapsed, diskOperations=ops, diskSampleNs=elapsed,
                   loaderPeakBytes=max(s["peakRSSBytes"] for s in stages),
                   tempPeakBytes=max(s["peakTempBytes"] for s in stages),
                   rebootSampled=any(s["stage"] == "F4" for s in stages))
    if rec["source"] in ("cosmos", "gremlin"):
        total, count = Decimal(0), 0
        with (directory / "charges.txt").open() as charges:
            for line in charges:
                try:
                    ru = Decimal(line.strip())
                except InvalidOperation as err:
                    raise ValueError("invalid RU") from err
                if not line.endswith("\n") or not ru.is_finite() or ru < 0:
                    raise ValueError("invalid RU sample")
                total += ru
                count += 1
        if total <= 0:
            raise ValueError("no measured request units")
        metrics.update(requestUnits=float(total), chargedResponses=count)
    return metrics


if __name__ == "__main__":
    record = json.load(sys.stdin)
    if sys.argv[1:] != [str(record[k]) for k in ("runId", "jobId", "source", "target", "startNs", "endNs")]:
        sys.exit("metrics identity mismatch")
    print(json.dumps(summarize(record, Path(os.environ["PRODSIM_ROUTE_DIR"])), allow_nan=False))
