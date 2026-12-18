#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Only operate on groups created and recorded by this campaign."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

from evidence import checksum, identity, read, require, save


def az(*args):
    raw = subprocess.check_output(["az", *args, "--output", "json", "--only-show-errors"], text=True)
    return json.loads(raw) if raw.strip() else None


def account():
    sub = az("account", "show")["id"]
    require(str(uuid.UUID(sub)) == sub.lower(), "invalid subscription")
    return sub


def verify(doc, run, sub, group):
    tags = doc["tags"]
    require(doc["subscription"] == sub and tags["runId"] == run and tags["project"] == "pggql-tools"
            and tags["purpose"] == "production-simulation" and tags["autoDelete"] == "true"
            and tags["ownerId"], "invalid local ownership")
    expected = f"/subscriptions/{sub}/resourceGroups/{doc['name']}"
    require(doc["id"].lower() == expected.lower() == group["id"].lower(), "resource group ID mismatch")
    require(all(group["tags"].get(k) == v for k, v in tags.items()), "resource group tag mismatch")


def existing(doc, run, sub):
    args = ("--subscription", sub, "--name", doc["name"])
    exists = az("group", "exists", *args)
    require(type(exists) is bool, "indeterminate group lookup")
    if exists:
        try:
            group = az("group", "show", *args)
        except subprocess.CalledProcessError as exc:
            # An asynchronous delete can finish between the two CLI calls.
            # Only a fresh, explicit negative lookup confirms disappearance.
            if exc.returncode == 3 and az("group", "exists", *args) is False:
                return False
            raise
        verify(doc, run, sub, group)
    return exists


def reserve(path, run, sub, name, pod, location):
    if path.exists():
        doc = read(path)
        require((doc["name"], doc["tags"]["pod"]) == (name, pod) and existing(doc, run, sub),
                "campaign resource missing or changed")
        return
    require(az("group", "exists", "--subscription", sub, "--name", name) is False,
            "refusing to adopt existing group")
    tags = dict(project="pggql-tools", purpose="production-simulation", pod=pod, runId=run,
                ownerId=uuid.uuid4().hex, autoDelete="true")
    doc = dict(name=name, subscription=sub, id=f"/subscriptions/{sub}/resourceGroups/{name}", tags=tags)
    path.parent.mkdir(parents=True, exist_ok=True)
    save(path, doc)
    group = az("group", "create", "--name", name, "--location", location, "--subscription", sub,
               "--tags", *(k + "=" + v for k, v in tags.items()))
    verify(doc, run, sub, group)


def teardown(owners, run, sub, poll, timeout):
    require(owners, "no ownership records")
    # Validate the entire inventory before the first mutation and recheck just before deletion.
    for doc in owners:
        existing(doc, run, sub)
    for doc in owners:
        if existing(doc, run, sub):
            az("group", "delete", "--subscription", sub, "--name", doc["name"], "--yes", "--no-wait")
    deadline = time.monotonic() + timeout
    while any(existing(doc, run, sub) for doc in owners):
        require(time.monotonic() < deadline, "deletion timed out")
        time.sleep(poll)
    resources = az("resource", "list", "--subscription", sub)
    require(isinstance(resources, list), "resource inventory unavailable")
    for resource in resources:
        require((resource.get("tags") or {}).get("runId") != run and
                all(not resource["id"].lower().startswith(d["id"].lower() + "/") for d in owners),
                "residual resource " + resource["id"])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--reserve", nargs=3, metavar=("GROUP", "POD", "LOCATION"))
    p.add_argument("--output", type=Path)
    p.add_argument("--wave", default="all")
    p.add_argument("--poll-interval", type=int, default=10)
    p.add_argument("--timeout", type=int, default=1800)
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args()
    run = os.environ["PRODSIM_RUN_ID"]
    identity(run, "", "")
    root = Path(os.environ["RESULTS_ROOT"]) / "runs" / run
    folder = root / "owners"
    if a.reserve:
        group, pod, location = a.reserve
        reserve(folder / (pod + ".json"), run, account(), group, pod, location)
        return
    owners = [read(x) for x in sorted(folder.glob("pod-*.json"))]
    path = a.output or root / ("teardown-dry.json" if a.dry_run else "teardown-receipt.json")
    require(not path.exists(), "receipt already exists")
    path.parent.mkdir(parents=True, exist_ok=True)
    rec = dict(runId=run, wave=a.wave, groups=[doc["id"] for doc in owners],
               status="DRY_RUN", startNs=time.time_ns())
    if not a.dry_run:
        teardown(owners, run, account(), a.poll_interval, a.timeout)
        rec.update(status="PASS", residualResources=0)
    rec.update(endNs=time.time_ns())
    rec["receiptSHA256"] = checksum(rec)
    save(path, rec)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, TypeError, KeyError, subprocess.SubprocessError, OSError) as exc:
        sys.exit(f"INCOMPLETE: {exc}")
