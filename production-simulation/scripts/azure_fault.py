#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Scoped recovery drills for dedicated simulation VMs. Never accept a container argument."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from urllib.request import build_opener, ProxyHandler, Request
from urllib.parse import urlsplit

from evidence import DRILLS, WAVES, SOURCES, checksum, identity, read, require, route, save, scenarios

SERVICES = {"postgres": ("sim-postgres-src", 5432), "age": ("sim-age-src", 5433),
            "neo4j44": ("sim-neo4j44", 7687), "neo4j526": ("sim-neo4j526", 7688),
            "pg19": ("sim-target-pg19", 5432)}
SITE = Path("/etc/pggql-sim")


def metadata():
    req = Request("http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01",
                  headers={"Metadata": "true"})
    with build_opener(ProxyHandler({})).open(req, timeout=5) as resp:
        return json.load(resp)


def authorize(dep, vm, role, event, run, source, target, job):
    pod, wave = dep["pod"], dep["wave"]
    require(dep.pop("receiptSHA256") == checksum(dep) and dep["mode"] == "azure" and
            dep["provisioningState"] == "Succeeded" and dep["runId"] == run, "wrong deployment")
    require((wave in ("wave3", "wave4") or
             (wave in DRILLS and run.startswith("drill-") and pod == DRILLS[wave]
              and dep["resourceGroup"] == f"rg-pggql-{run}-{pod}")) and source in SOURCES[pod] and target in ("pg18", "pg19"),
            "outside recovery matrix")
    scale, = WAVES[wave]
    from evidence import COSMOS_DRILLS
    if wave in COSMOS_DRILLS:
        require(role == "sourceVm" and event in COSMOS_DRILLS[wave], "invalid live drill")
        scenario = event
    else:
        scenario = scenarios(scale, source, target, wave)
    name = route(pod, scale, source, target, scenario)
    require((wave in COSMOS_DRILLS or event in ("F2", "F3", "F4")) and event in scenario.split("+") and
            identity(run, wave, name)[0] == job, "wrong fault or job")
    require(role == "sourceVm" or (role == "targetPg19Vm" and event == "F3"), "wrong VM role")
    tags = {item["name"]: item["value"] for item in vm["tagsList"]}
    require(all(tags.get(k) == v for k, v in dict(runId=run, project="pggql-tools", autoDelete="true",
            purpose="production-simulation", pod=pod, wave=wave).items()), "VM tags mismatch")
    require(vm["subscriptionId"] == dep["subscription"] and
            vm["resourceGroupName"].lower() == dep["resourceGroup"].lower() and
            vm["name"] == ("source-vm" if role == "sourceVm" else "target-pg19-vm") and
            vm["resourceId"].lower() == dep[role]["vmId"].lower(), "not this run's VM")
    return name


def reachable(host, port):
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except ConnectionRefusedError:
        return False


def wait_up(host, port):
    for _ in range(120):
        if reachable(host, port):
            return
        time.sleep(1)
    raise ValueError("service did not return")


def observe(is_down):
    start = time.monotonic_ns()
    probes = 0
    while True:
        require(is_down(), "service available during outage")
        probes += 1
        elapsed = (time.monotonic_ns() - start) // 1000000
        if elapsed >= 45000:
            return dict(downMs=elapsed, failedProbes=probes)
        time.sleep(1)


def docker_outage(key, job):
    container, port = SERVICES[key]
    host = "127.0.0.1"
    require(reachable(host, port), "service unavailable before injection")
    # Also restore if the controlling process dies or SSH is interrupted.
    unit = "pggql-restore-" + job
    subprocess.run(["systemd-run", "--quiet", "--unit", unit, "--on-active=180s",
                    "/usr/bin/docker", "start", container], check=True, timeout=10)
    try:
        subprocess.run(["docker", "stop", "--time", "30", container], stdout=subprocess.DEVNULL,
                       check=True, timeout=60)
        data = observe(lambda: not reachable(host, port))
    finally:
        subprocess.run(["docker", "start", container], stdout=subprocess.DEVNULL, check=True, timeout=30)
        wait_up(host, port)
        subprocess.run(["systemctl", "stop", unit + ".timer"], check=True, timeout=15)
    if key.startswith("neo4j"):
        for _ in range(90):
            if subprocess.run(["docker", "exec", container, "cypher-shell", "-u", "neo4j", "-p",
                               "password", "RETURN 1;"], capture_output=True, timeout=20).returncode == 0:
                break
            time.sleep(2)
        else:
            raise ValueError("Bolt did not recover")
    else:
        for _ in range(90):
            if subprocess.run(["pg_isready", "-h", host, "-p", str(port), "-U", "postgres"],
                              capture_output=True, timeout=10).returncode == 0:
                break
            time.sleep(2)
        else:
            raise ValueError("PostgreSQL did not recover")
    return dict(data, method="docker-stop", container=container)


def reader_outage(directory, job):
    # CSV has no server. Cosmos is managed and shared. Interrupt this job's
    # source I/O only, requiring acknowledgement from an actual read.
    flag = directory / "F2.offline"
    ack = directory / "F2.blocked"
    require(not ack.exists(), "stale reader acknowledgement")
    flag.touch(exist_ok=False)
    try:
        data = observe(flag.exists)
        require(ack.read_text() == job, "no source read encountered the outage")
    finally:
        flag.unlink()
    return dict(data, method="reader-offline")


def main(args):
    remote = args == ["--pg19"]
    if remote:
        args = json.load(sys.stdin)
    event, run, src, target, job = args
    require(event in ("F2", "F3", "F4"), "unsupported driver event")
    require(os.geteuid() == 0 and sys.platform == "linux", "requires dedicated Linux VM")
    dep = read(SITE / "deployment.json")
    name = authorize(dep, metadata(), "targetPg19Vm" if remote else "sourceVm", *args)
    if remote:
        data = docker_outage("pg19", job)
    else:
        directory = Path(os.environ["PRODSIM_ROUTE_DIR"]).resolve()
        require(directory.parts[-3:] == (run, dep["wave"], name), "wrong route directory")
        if event == "F4":
            pending = read(directory / "pending.json")
            require(os.getenv("PRODSIM_ALLOW_REBOOT") == run and pending["receipt"]["jobId"] == job and
                    pending["proof"]["beforeBoot"] == Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                    "reboot not authorized or stale")
            save(directory / "F4-request.json", dict(runId=run, jobId=job,
                 beforeBoot=pending["proof"]["beforeBoot"], vmId=dep["sourceVm"]["vmId"]))
            os.sync()
            subprocess.run(["systemctl", "reboot"], check=True)
            return
        if event == "F3":
            host = dep["targetPg19Vm"]["privateIp"]
            uri = urlsplit(os.environ["PGGQL_TARGET_DSN"])
            require(uri.hostname == host and (uri.port or 5432) == 5432 and reachable(host, 5432),
                    "wrong or unavailable target")
            cmd = ["ssh", "-T", "-oBatchMode=yes", "-oIdentitiesOnly=yes", "-oStrictHostKeyChecking=yes",
                   "-oUserKnownHostsFile=" + str(SITE / "known_hosts"), "-i", str(SITE / "f3"),
                   "azureuser@" + host]
            result = json.loads(subprocess.check_output(cmd, input=json.dumps(args), text=True, timeout=480))
            require(result["jobId"] == job and result["event"] == event and result["restored"] is True and
                    reachable(host, 5432), "wrong target response")
            print(json.dumps(result))
            return
        data = docker_outage(src, job) if src in SERVICES else reader_outage(directory, job)
    print(json.dumps(dict(data, event=event, jobId=job, runId=run, restored=True, unavailable=True,
                          service="target" if event == "F3" else "source")))


if __name__ == "__main__":
    main(sys.argv[1:])
