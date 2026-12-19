#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the original matrix once. Only an authorized, pending F4 can start a continuation."""
from contextlib import closing
from email.utils import formatdate
from http.client import HTTPConnection, HTTPSConnection, HTTPException
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import quote, urlsplit

import azure_fault
from evidence import file_sha, identity, matrix, read, require, save

BASE = Path("/home/azureuser/pggql-sim")
SITE = Path("/etc/pggql-sim")
UNIT = "pggql-matrix.service"


def boot():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def disk():
    require(os.path.ismount("/data"), "/data not mounted")
    uuid = subprocess.check_output(["findmnt", "-n", "-o", "UUID", "--mountpoint", "/data"], text=True).strip()
    require(uuid, "unknown /data UUID")
    return uuid


def fingerprint():
    scripts = BASE / "production-simulation/scripts"
    files = [SITE/"matrix.sh", BASE/"bin/pggql-tools", BASE/"bin/pggql-sim"]
    files.extend(p for p in scripts.iterdir() if p.suffix in (".sh", ".py", ".json"))
    files.extend(p for p in SITE.iterdir() if p.suffix in (".py", ".json") and p.name != "arm.json")
    return {str(p): file_sha(p) for p in files}


def pending_job(folder, arm, dep, vm, current):
    run, wave, pod = arm["run"], arm["wave"], arm["pod"]
    pending = [p.parent for p in folder.glob(pod + "-*/pending.json")
               if not (folder/(p.parent.name + "-receipt.json")).exists()]
    require(len(pending) == 1 and arm["recovery"] and dep["wave"] == wave and dep["pod"] == pod,
            "expected one authorized unfinished F4")
    d, = pending
    record = read(d / "pending.json")
    rec = record["receipt"]
    job = identity(run, wave, d.name)[0]
    require(d.name in matrix(wave) and d.name.endswith("F4") and rec["jobId"] == job
            and rec["revision"] == arm["revision"] and rec["routeId"] == d.name, "unexpected pending route")
    request = read(d / "F4-request.json")
    before = record["proof"]["beforeBoot"]
    require(before and before != current and request == dict(beforeBoot=before, runId=run, jobId=job,
            vmId=dep["sourceVm"]["vmId"]), "unrequested or unobserved reboot")
    if (d / "F4.json").exists():
        require(read(d / "F4.json")["afterBoot"] == current, "second unplanned reboot")
    require(azure_fault.authorize(dep, vm, "sourceVm", "F4", run, rec["source"], rec["target"], job)
            == d.name, "wrong continuation")
    return rec


def cosmos_ready(cosmos, checks=None):
    """Check the deployed containers with the loader identity. Never follow redirects."""
    host = urlsplit(cosmos["endpoint"]).hostname
    require(host == cosmos["accountName"] + ".documents.azure.com", "unexpected Cosmos endpoint")
    try:
        with closing(HTTPConnection("169.254.169.254", timeout=5)) as imds:
            imds.request("GET", "/metadata/identity/oauth2/token?api-version=2018-02-01"
                         "&resource=https%3A%2F%2Fcosmos.azure.com", headers={"Metadata": "true"})
            response = imds.getresponse()
            if response.status != 200:
                print(f"Managed identity unavailable (HTTP {response.status})", flush=True)
                return False
            token = json.loads(response.read())["access_token"]
        headers = {"Authorization": quote("type=aad&ver=1.0&sig=" + token, safe=""),
                   "x-ms-date": formatdate(usegmt=True), "x-ms-version": "2018-12-31"}
        observed = {}
        for key in ("verticesContainer", "gremlinContainer"):
            path = "/dbs/{}/colls/{}".format(quote(cosmos["databaseName"], safe=""), quote(cosmos[key], safe=""))
            with closing(HTTPSConnection(host, timeout=10)) as conn:
                conn.request("GET", path, headers=headers)
                response = conn.getresponse()
                if response.status != 200 or json.loads(response.read())["id"] != cosmos[key]:
                    print(f"Cosmos {key} unavailable (HTTP {response.status})", flush=True)
                    return False
                observed[key] = response.status
        if checks is not None:
            checks.update(observed)
    except (OSError, HTTPException, ValueError, KeyError):
        return False
    return True


def ready(dep):
    probes = [["pg_isready", "-h", dep[k]["privateIp"], "-U", "postgres"]
              for k in ("targetPg18Vm", "targetPg19Vm")]
    if dep["pod"] == "pod-b":
        probes.extend(["pg_isready", "-h", "127.0.0.1", "-p", port, "-U", "postgres"]
                      for port in ("5432", "5433"))
    if dep["pod"] == "pod-a":
        probes.extend(["docker", "exec", name, "cypher-shell", "-u", "neo4j", "-p", "password", "RETURN 1;"]
                      for name in ("sim-neo4j44", "sim-neo4j526"))
    deadline = time.monotonic() + 600
    checks = {}
    if dep["pod"] == "pod-c":
        while not cosmos_ready(dep["cosmos"], checks):
            require(time.monotonic() < deadline, "Cosmos readiness timed out")
            time.sleep(5)
    for probe in probes:
        while True:
            try:
                if subprocess.run(probe, timeout=20, capture_output=True).returncode == 0:
                    break
            except subprocess.TimeoutExpired:
                pass
            require(time.monotonic() < deadline, "database readiness timed out")
            time.sleep(3)
    return checks


def readiness_proof(folder, rec, current, checks, started_ns):
    # Only record successful checks. Never retain managed identity tokens or HTTP bodies.
    path = folder/rec["routeId"]/"F4-ready.json"
    if path.exists():
        proof = read(path)
        require(proof["afterBoot"] == current and proof["jobId"] == rec["jobId"], "stale readiness proof")
        return
    service_type = subprocess.check_output(["systemctl", "show", UNIT, "-p", "Type", "--value"],
                                           text=True).strip()
    require(service_type == "exec", "expected systemd Type=exec")
    save(path, dict(jobId=rec["jobId"], afterBoot=current, serviceType=service_type,
                    invocation=os.environ["INVOCATION_ID"], startedNs=started_ns, endNs=time.time_ns(),
                    cosmos=checks))


def arm(run, wave, pod, revision, recovery):
    identity(run, wave, "")
    require(any(n.startswith(pod+"-") for n in matrix(wave)), "wrong pod")
    SITE.mkdir(mode=0o700, exist_ok=True)
    with (SITE/"matrix.sh").open("x") as out:
        out.write(sys.stdin.read())
    save(SITE/"arm.json", dict(run=run, wave=wave, pod=pod, revision=revision, boot=boot(),
                              disk=disk(), recovery=recovery == "simfault", hashes=fingerprint()))
    with (Path("/etc/systemd/system") / UNIT).open("x") as unit:
        unit.write(f"""[Unit]
After=network-online.target docker.service
Wants=network-online.target
RequiresMountsFor=/data
ConditionPathIsMountPoint=/data
[Service]
# Allow the boot target to finish while a long recovery runs.
Type=exec
UMask=0077
ExecStart=/usr/bin/python3 {Path(__file__).resolve()} run
StandardOutput=append:{SITE}/matrix.log
StandardError=inherit
[Install]
WantedBy=multi-user.target
""")
    subprocess.run(["systemctl", "daemon-reload"], check=True)
    if recovery == "simfault":
        subprocess.run(["systemctl", "enable", UNIT], check=True)
    subprocess.run(["systemctl", "start", "--no-block", UNIT], check=True)


def run_matrix():
    state = read(SITE/"arm.json")
    require(state["disk"] == disk() and state["hashes"] == fingerprint(), "mount or original inputs changed")
    current = boot()
    args = ["bash", str(SITE/"matrix.sh")]
    folder = BASE/"production-simulation/results/runs"/state["run"]/state["wave"]
    if not (SITE/"started").exists():
        require(current == state["boot"], "unexpected reboot before start")
        if state["wave"] in ("drill-c", "drill-live", "drill-geo"):
            ready(read(SITE/"deployment.json"))
        save(SITE/"started", {"boot": current})
    else:
        dep = read(SITE/"deployment.json")
        rec = pending_job(folder, state, dep, azure_fault.metadata(), current)
        started = time.time_ns()
        checks = ready(dep)
        if state["wave"] in ("drill-a", "drill-c"):
            readiness_proof(folder, rec, current, checks, started)
        print("Resuming authorized F4", rec["routeId"], flush=True)
        args.append("--continue-reboot")
    result = subprocess.run(args)
    if not result.returncode and state["recovery"]:
        subprocess.run(["systemctl", "disable", UNIT], check=True)
    return result.returncode


if __name__ == "__main__":
    if sys.argv[1] == "arm":
        arm(*sys.argv[2:])
    elif sys.argv[1:] == ["run"]:
        sys.exit(run_matrix())
    else:
        sys.exit("unknown matrix service operation")
