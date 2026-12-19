#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Authoritative matrix and validation of raw, run-scoped migration evidence."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import statistics
import sys
import tempfile
import uuid

import activity
from azure_metrics import summarize
import target_stats

ROOTS = json.loads(Path(__file__).with_name("roots.json").read_text())
SOURCES = {"pod-a": ("csv", "neo4j44", "neo4j526"), "pod-b": ("postgres", "age"),
           "pod-c": ("cosmos", "gremlin")}
SCALES = {"wave0": ("tiny",), "wave1": ("tiny", "p0"), "wave2": ("p1",),
          "wave3": ("p2",), "wave4": ("p3",)}

DRILLS = {"drill": "pod-b", "drill-a": "pod-a", "drill-c": "pod-c", "drill-live": "pod-c", "drill-geo": "pod-c"}
LIVE_SCENARIOS = ("network", "live429")
GEO_SCENARIOS = ("timeout", "region")
COSMOS_DRILLS = {"drill-live": LIVE_SCENARIOS, "drill-geo": GEO_SCENARIOS}
RECOVERY = ("wave3", "wave4", *DRILLS)
WAVES = {**SCALES, **dict.fromkeys(DRILLS, ("p0",))}


def wave_pods(wave):
    if wave in DRILLS:
        pod = DRILLS[wave]
        return {pod: SOURCES[pod]}
    return SOURCES if wave != "wave0" else {"local": ("csv", "postgres", "age", "neo4j526")}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def threshold_rows(total, event):
    return total * {"F1": 25, "F2": 40, "F3": 60, "F4": 75}[event] // 100


def scenarios(scale, source, target, wave=None):
    require(wave not in COSMOS_DRILLS, "live drills require an explicit scenario")
    if wave in DRILLS:
        require(scale == "p0" and source in SOURCES[DRILLS[wave]], "invalid drill scope")
        scale = "p3"
    if scale in ("tiny", "p0", "p1"):
        return "F1"
    if scale == "p3":
        return "F1+F2" if target == "pg18" else "F3+F4"
    if target == "pg18":
        return "F2" if source in ("postgres", "neo4j44", "cosmos") else "F1"
    return "F4" if source in ("age", "neo4j526", "gremlin") else "F3"


def matrix(wave):
    pods = wave_pods(wave)
    for scale in WAVES[wave]:
        for pod, sources in pods.items():
            for source in sources:
                for target in ("pg18", "pg19"):
                    if wave in COSMOS_DRILLS:
                        for scenario in COSMOS_DRILLS[wave]:
                            yield route(pod, scale, source, target, scenario)
                        continue
                    yield route(pod, scale, source, target, "")
                    if scale != "tiny" or (pod, source, target) == ("local", "postgres", "pg18"):
                        yield route(pod, scale, source, target, scenarios(scale, source, target, wave))


def route(pod, scale, source, target, scenario):
    base = "-".join((pod, scale, source, target))
    return base + ("-fault-" + scenario if scenario else "")


def identity(run, wave, name):
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", run), "invalid run ID")
    key = uuid.uuid5(uuid.NAMESPACE_URL, "/".join(("pggql", run, wave, name)))
    return str(key), "sim_" + key.hex


def sha(data):
    return hashlib.sha256(data).hexdigest()


def file_sha(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def checksum(obj):
    return sha(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode())


def read(path):
    return json.loads(path.read_bytes())


def save(path, obj):
    # Publish only complete files and never replace an existing proof.
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent) as f:
        json.dump(obj, f, indent=2)
        f.write("\n")
        f.flush()
        os.link(f.name, path)


def plan_hash(plan):
    obj = {k: plan[k] for k in ("config", "sourceFingerprint", "numericRuleVersion")}
    data = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    for c in "<>&\u2028\u2029":
        data = data.replace(c, "\\u%04x" % ord(c))
    return sha(data.encode())


FINAL_PHASES = ("finalizeInit", "vacuum.nodes", "vacuum.edges", "adjacencyBounds",
                "adjacencyOut", "adjacencyIn", "adjacencyStats", "analyzeEdgeMap", "finalizeState")
VERIFY_PHASES = ("graphCheck", "adjacencyCheck", "sourceSnapshot", "targetCounts",
                 "targetNodes", "targetEdges", "samplesAndDigests", "gql")


def phase_times(stage, report):
    phases = report["phaseNs"]
    require(isinstance(phases, dict) and all(type(t) is int and t > 0 for t in phases.values()),
            "invalid phase duration " + stage)
    if stage == "verify":
        expected = VERIFY_PHASES
    else:
        expected = ("prepare",)
        if stage != "replay":
            # A resume can start in STAGE_EDGES, or finish a previously committed node phase.
            if stage == "load" or report["nodeRows"] or "nodes" in phases:
                expected += ("nodes", "finalizeNodes")
            expected += ("edges", *FINAL_PHASES)
    require(set(phases) == set(expected), "missing or unexpected phases " + stage)
    require(type(report["durationMs"]) is int and sum(phases.values()) // 1_000_000 == report["durationMs"],
            "phase total mismatch " + stage)
    if stage != "verify":
        final = sum(phases.get(k, 0) for k in FINAL_PHASES)
        require(type(report["finalizeMs"]) is int and final // 1_000_000 == report["finalizeMs"],
                "finalization phase mismatch")
    return {k: phases[k] / 1e6 for k in expected}


def verify_readiness(status, proof, pod, job, start):
    expected = {"verticesContainer": 200, "gremlinContainer": 200} if pod == "pod-c" else {}
    require(status["afterBoot"] == proof["afterBoot"] and status["jobId"] == job
            and status["serviceType"] == "exec" and re.fullmatch("[0-9a-f]{32}", status["invocation"])
            and start < status["startedNs"] < status["endNs"] <= proof["observedNs"]
            and status["cosmos"] == expected, "invalid post-boot readiness evidence")


def verify_edge_position(position, committed, resume=None, status=None):
    require(set(position) == {"batch", "mappingIndex", "consumed", "pageLen"} and
            all(type(x) is int for x in position.values()) and
            0 < position["batch"] <= committed and position["mappingIndex"] >= 0 and
            0 < position["consumed"] <= position["pageLen"], "invalid Cosmos edge position")
    if resume is not None:
        require(position["batch"] + resume["edgeBatches"] + resume["skippedEdgeBatches"]
                == status["lastEdgeBatch"], "Cosmos resume batch mismatch")


def validate(directory, run, wave, rec):
    pod, scale, src, target, fault = (rec[k] for k in ("pod", "scale", "source", "target", "scenario"))
    name = route(pod, scale, src, target, fault)
    require(pod in (*SOURCES, "local") and scale in WAVES[wave] and target in ("pg18", "pg19")
            and src in SOURCES.get(pod, sum(SOURCES.values(), ())), "unexpected route")
    job, graph = identity(run, wave, name)
    require((rec["runId"], rec["wave"], rec["routeId"], rec["jobId"], rec["targetGraph"]) ==
            (run, wave, name, job, graph), "route identity")
    require(rec["format"] in (2, 3, 4) and rec["status"] == "PASS" and rec["cache"] == "disabled", name)
    if "targetExecution" in rec:
        require(rec["targetExecution"] in ("solo", "parallel"), "unknown target execution mode")
    require(rec["synchronousCommit"] == "on" and rec["serverVersion"] == int(target[2:]) and rec["extensionVersion"] == "1.0.0", "server")
    spec = ROOTS[scale]
    n, total = spec["nodes"], spec["rows"]
    e = total - n
    root = spec["gremlin" if src == "gremlin" else "range"]
    for b in ("cli", "sim"):
        require(re.fullmatch("[a-f0-9]{64}", rec["binaries"][b]), "binary hash")
    require(re.fullmatch("[a-f0-9]{40}", rec["revision"]), "revision")
    files = rec["files"]

    def artifact(key):
        data = (directory / key).read_bytes()
        require(sha(data) == files[key], "file hash " + key)
        return data

    def report(stage):
        return json.loads(artifact(stage + ".json"))

    require(not directory.is_symlink(), "route directory alias")
    require(set(files) == {f.name for f in directory.iterdir()}, "artifact list mismatch")
    for key in files:
        require(Path(key).name == key and not (directory / key).is_symlink(), "invalid artifact")
        require(file_sha(directory / key) == files[key], "file hash " + key)
    artifact("config.yaml")
    artifact("config.json")
    manifest = report("manifest")
    require((manifest["seed"], manifest["shards"], manifest["rootSha256"]) ==
            (20260829, spec["shards"], spec["fixture"]), "input manifest")
    live = wave in COSMOS_DRILLS
    require((fault in COSMOS_DRILLS[wave]) if live else fault not in LIVE_SCENARIOS + GEO_SCENARIOS,
            "wrong wave for live fault")
    if live:
        from live_cosmos import verify_live
        expected_execution = "parallel" if fault == "region" else "solo"
        require(name in matrix(wave) and rec["format"] == 4 and rec["targetExecution"] == expected_execution
                and "429.jsonl" not in files and "injections" not in rec, "unexpected live scenario")
        verify_live(rec, report("live"), [json.loads(line) for line in artifact("pages.jsonl").splitlines()])
    events = [] if live or fault in ("", "429") else fault.split("+")
    steps = ["config", "plan"] + events + (["resume"] if events else ["load", "replay"])
    if events and wave in RECOVERY:
        steps.append("replay")
    steps += ["verify", "publish", "status", "rangedigest"]
    require([s["stage"] for s in rec["stages"]] == steps, "missing or reordered stages")
    phases, pg, traces = {}, {}, {}
    sampled = set(events) | (set(steps) & {"load", "resume", "replay", "verify"})
    expected_pg = {f"{stage}-pg-{point}.json" for stage in sampled for point in ("before", "after")}
    require({k for k in files if k.endswith(("-pg-before.json", "-pg-after.json"))}
            == (expected_pg if rec["format"] >= 3 else set()), "PostgreSQL artifact list")
    expected_traces = {stage + "-activity.jsonl" for stage in sampled} if rec["format"] == 4 else set()
    require({k for k in files if k.endswith("-activity.jsonl")} == expected_traces, "activity artifact list")
    end = rec["startNs"]
    database_oid = None
    for s in rec["stages"]:
        require(end <= s["startNs"] < s["endNs"] <= rec["endNs"], "stage outside run")
        require(s["stage"] == "F4" or s["peakRSSBytes"] > 0 and s["peakTempBytes"] >= 0, "missing resource metrics")
        require(abs(s["endNs"] - s["startNs"] - s["durationNs"]) < 100000000, "clock discrepancy")
        require(s["durationNs"] > 0, "invalid time")
        if s["stage"] != "F4":
            require(s["blockInputs"] >= 0 and s["blockOutputs"] >= 0, "missing block IO")
        stage = s["stage"]
        if stage in ("load", "resume", "replay", "verify"):
            r = report(stage)
            require(0 <= r["durationMs"] <= s["durationNs"] // 1000000 + 1, "invalid duration")
            if rec["format"] >= 3:
                phases[stage] = phase_times(stage, r)
            else:
                require("phaseNs" not in r, "unexpected v3 report in v2 receipt")
        if rec["format"] >= 3 and stage in sampled:
            before, after = (report(f"{stage}-pg-{point}") for point in ("before", "after"))
            target_stats.validate_snapshot(before, rec, stage, "before")
            target_stats.validate_snapshot(after, rec, stage, "after")
            require(database_oid in (None, before["databaseOid"]), "target database changed between stages")
            database_oid = after["databaseOid"]
            require(end <= before["sampleNs"] <= s["startNs"] and s["endNs"] <= after["sampleNs"],
                    "PostgreSQL snapshot outside stage boundaries")
            end = after["sampleNs"]
            pg[stage] = dict(settings=before["settings"], settingsChanged=before["settings"] != after["settings"],
                             delta=target_stats.deltas(before, after), tables=after["tables"])
            if rec["format"] == 4:
                traces[stage] = activity.summarize(directory / (stage + "-activity.jsonl"), rec, s, database_oid)
        else:
            end = s["endNs"]
    require(sum(s["durationNs"] for s in rec["stages"]) <= rec["endNs"] - rec["startNs"] + 1000000,
            "stages exceed total duration")
    plan, summary = report("plan"), report("plan-report")
    stamp = datetime.datetime.fromisoformat(plan["createdAt"].replace("Z", "+00:00")).timestamp()
    plan_stage = rec["stages"][1]
    require(plan_stage["startNs"] - 1000000 <= stamp * 1e9 <= plan_stage["endNs"] + 1000000, "stale plan")
    kind = {"neo4j44": "neo4j", "neo4j526": "neo4j", "gremlin": "cosmos"}.get(src, src)
    if kind == "cosmos":
        require(plan["config"]["source"]["cosmos"]["mode"] == ("gremlin" if src == "gremlin" else "nosql"),
                "Cosmos API mismatch")
    require(plan["config"]["source"]["kind"] == kind and plan["config"]["target"]["graph"] == graph
            and plan["config"]["target"]["mode"] == "create",
            "source or target mismatch")
    require(plan["planHash"] == plan_hash(plan) == summary["planHash"] == rec["planHash"], "plan hash")
    require((plan["estimatedNodes"], plan["estimatedEdges"]) == (n, e), "plan counts")
    require(summary["targetGraph"] == graph and summary["command"] == "plan" and
            summary["sourceFingerprint"] == plan["sourceFingerprint"] and
            summary["createdAt"] == plan["createdAt"], "plan report")
    checkpoint = [0, 0]
    for i, event in enumerate(events):
        proof = report(event)
        require(proof["jobId"] == job and proof["planHash"] == plan["planHash"] and
                proof["event"] == event and proof["command"] == ("resume" if i else "load"), "fault binding")
        artifact(event + "-attempt.json")
        threshold = threshold_rows(total, event)
        require(sum(checkpoint) < threshold <= proof["observed"] <= sum(proof["committed"]) < total,
                "no progress or no remaining rows")
        require(proof["observed"] <= threshold + max(1, total // 10), "late fault")
        checkpoint = proof["committed"]
        require(len(checkpoint) == 2 and 0 <= checkpoint[0] <= n and 0 <= checkpoint[1] <= e, "checkpoint")
        # Historical drill-c receipts predate cursor sampling. A new route
        # must provide both positions or neither, never a partial pair.
        if wave == "drill-c":
            if i == 0:
                sampled = "edgePosition" in proof
            require(sampled == ("edgePosition" in proof), "missing Cosmos edge position")
            if sampled:
                final = i == len(events) - 1
                verify_edge_position(proof["edgePosition"], checkpoint[1],
                                     report("resume") if final else None, report("status") if final else None)
        if event == "F1":
            require(proof["exit"] == -9, "SIGKILL not observed")
        elif event in ("F2", "F3"):
            require(proof["exit"] != 0 and proof["unavailable"] is True and proof["downMs"] >= 45000 and
                    proof["service"] == ("source" if event == "F2" else "target"), "outage not observed")
            if rec.get("faultDriver") == "azure-v1":
                obs = report(event + "-outage")
                require(obs["restored"] is True and obs["runId"] == run and obs["failedProbes"] >= 2 and
                        all(obs[k] == proof[k] for k in ("method", "jobId", "event", "unavailable", "service", "downMs")),
                        "service did not recover")
                if event == "F2" and src in ("csv", "cosmos", "gremlin"):
                    require(proof["method"] == "reader-offline" and artifact("F2.blocked").decode() == job
                            and "F2.offline" not in files, "reader did not observe outage")
                else:
                    expected_container = {"age": "sim-age-src", "postgres": "sim-postgres-src",
                                          "neo4j44": "sim-neo4j44", "neo4j526": "sim-neo4j526"}
                    container = "sim-target-pg19" if event == "F3" else expected_container[src]
                    require(obs["container"] == container and proof["method"] == "docker-stop", "wrong service")
        elif event == "F4":
            pending = report("pending")
            if "inputs" in pending:
                require(all(pending["inputs"][k] == files[k]
                            for k in ("manifest.json", "plan.json", "config.yaml")), "changed reboot inputs")
            require(pending["receipt"]["jobId"] == job and pending["receipt"]["binaries"] == rec["binaries"]
                    and pending["proof"]["beforeBoot"] == proof["beforeBoot"], "wrong pending job")
            if rec.get("faultDriver") == "azure-v1":
                request = report("F4-request")
                require((request["runId"], request["jobId"], request["beforeBoot"]) ==
                        (run, job, proof["beforeBoot"]), "missing reboot request")
            if wave in ("drill-a", "drill-c"):
                verify_readiness(report("F4-ready"), proof, pod, job, pending["startNs"])
            require(proof["beforeBoot"] and proof["afterBoot"] and proof["beforeBoot"] != proof["afterBoot"],
                    "reboot not observed")
        else:
            raise ValueError("unknown fault")
    if fault == "429":
        rows = [json.loads(s) for s in artifact("429.jsonl").splitlines()]
        require(src in ("cosmos", "gremlin") and len(rows) == rec["injections"] > 0 and
                all(x["status"] == 429 and x["synthetic"] and x["waitMs"] >= x["retryAfterMs"] > 0
                    and x["request"] for x in rows), "429 not observed")
    shadow = "pgt_mig_" + job.replace("-", "")
    for step in steps[2 + len(events):]:
        r = report(step)
        require((r["jobId"], r["targetGraph"]) == (job, graph), "job or graph mismatch " + step)
        if step in ("load", "resume", "replay", "verify"):
            require(r["shadowGraph"] == r["storageSchema"] == shadow, "wrong private schema")
        if step != "rangedigest":
            require(r["command"] == ("resume" if step == "replay" else step), "command " + step)
        if step in ("load", "resume", "replay", "status"):
            require(r["planHash"] == plan["planHash"], "wrong plan " + step)
        if step in ("load", "resume", "replay"):
            require(r["writerWorkers"] > 0, "missing worker count")
            expected = (0, 0) if step == "replay" else (n - checkpoint[0], e - checkpoint[1])
            require(r["state"] == "FINALIZE_GRAPH" and (r["nodeRows"], r["edgeRows"]) == expected,
                    "incorrect rows written " + step)
            require(0 <= r["finalizeMs"] <= r["durationMs"], "finalization time")
        if step in ("publish", "status"):
            require(r["state"] == "PUBLISHED" and r["storageSchema"] == graph, "publish")
    v = report("verify")
    a, b, c = [v["tier%d" % i] for i in (1, 2, 3)]
    require(v["status"] == "PASS" and not v.get("mismatches") and all(x["passed"] is True
            for x in (v, a, b, c)), "verify")
    require(a["adjacencyChecked"] is True and a["uncompactedDeltaRows"] == a["degreeMismatches"] == 0,
            "adjacency")
    for k, count in (("Node", n), ("Edge", e)):
        require(all(a[p + k + "s"] == count for p in ("source", "mapped", "target")), "counts")
        require(a["source" + k + "Props"] == a["target" + k + "Props"] > 0, "property totals")
        labels = a["source" + k + "LabelsHist"]
        require(labels == a["target" + k + "LabelsHist"] and sum(labels.values()) == count,
                "label histogram")
        require(a["duplicate" + k + "s"] == b[k.lower() + "Mismatches"] == 0, "duplicates or mismatches")
        h = b["source" + k + "Digest"]
        require(re.fullmatch("[0-9a-f]{64}", h) and h == b["target" + k + "Digest"], "digest")
        require(c["gql" + k + "Count"] == count, "GQL counts")
    require({"walk_in", "walk_out"} <= {x["name"] for x in c["gqlChecks"]
            if x["passed"] and x["expected"] == x["actual"] > 0}, "missing walk checks")
    d = report("rangedigest")
    require(d["status"] == "PASS" and d["expectedRoot"] == d["actualRoot"] == root and
            d["fixtureRoot"] == spec["fixture"] and d["actualRows"] == d["expectedRows"] == total
            and d["leafCount"] == spec["leaves"], "range mismatch")
    metric = None
    if "metrics.json" in files:
        metric = report("metrics")
        require(metric["jobId"] == job and metric["runId"] == run and
                metric["startNs"] == rec["startNs"] and metric["endNs"] == rec["endNs"] and
                metric["diskIOPS"] >= 0 and metric["loaderPeakBytes"] > 0 and metric["tempPeakBytes"] >= 0,
                "missing resource telemetry")
        if metric.get("driver") == "azure-linux-v1":
            require(metric == summarize(rec, directory), "raw telemetry mismatch")
            proof = report("F4") if "F4" in events else None
            expected_boot = proof["beforeBoot"] if proof else rec["stages"][0]["diskStart"]["bootId"]
            for stage in rec["stages"]:
                require(stage["diskStart"]["bootId"] == expected_boot, "wrong boot for disk window")
                if stage["stage"] == "F4":
                    expected_boot = proof["afterBoot"]
        if src in ("cosmos", "gremlin"):
            require(metric["requestUnits"] > 0, "missing Cosmos request units")
    written = report("resume" if events else "load")
    return {"routeId": name, "format": rec["format"], "phaseMs": phases, "postgres": pg, "activity": traces,
            "pod": pod, "startNs": rec["startNs"], "endNs": rec["endNs"],
            "targetExecution": rec.get("targetExecution"),
            "rebootGapMs": (next(s["endNs"] for s in rec["stages"] if s["stage"] == "F4")
                            - traces["F4"]["endNs"]) / 1e6 if "F4" in traces else None,
            "metrics": metric, "workers": written["writerWorkers"],
            "batchRows": plan["config"]["limits"]["batchRows"], "finalizeMs": written["finalizeMs"],
            "platform": rec["platform"], "binaries": rec["binaries"], "revision": rec["revision"], "targetRootSHA256": d["actualRoot"], "nodes": a["targetNodes"],
            "edges": a["targetEdges"], "stageMs": {x["stage"]: x["durationNs"] / 1e6 for x in rec["stages"]},
            "peakRSSBytes": max(x["peakRSSBytes"] for x in rec["stages"] if x["peakRSSBytes"])}


def classify_execution(rows):
    """Check whole routes on each shared loader, including older receipts without a mode."""
    for row in rows:
        overlaps = [other["routeId"] for other in rows
                    if other is not row and other["pod"] == row["pod"]
                    and other["startNs"] < row["endNs"] and row["startNs"] < other["endNs"]]
        row["overlappingRoutes"] = overlaps
        # A requested diagnostic pair remains diagnostic even if one process started late.
        row["targetExecution"] = "parallel" if overlaps or row["targetExecution"] == "parallel" else "solo"


def collect(folder, wave, run, clean_only=False):
    expected = {n for n in matrix(wave) if not clean_only or "-fault-" not in n}
    actual = {p.name.removesuffix("-receipt.json") for p in folder.glob("*-receipt.json")}
    route_dirs = {p.name for p in folder.iterdir() if p.is_dir() and p.name.startswith(("pod-", "local-"))}
    require(actual == expected, f"matrix missing {sorted(expected-actual)}, extra {sorted(actual-expected)}")
    require(route_dirs == expected, "incomplete or extra route directories")
    rows, versions, hardware, loaders = [], set(), {}, {}
    if wave != "wave0":
        for pod in wave_pods(wave):
            dep = read(folder / (pod + "-deployment.json"))
            require(dep.pop("receiptSHA256") == checksum(dep) and dep["runId"] == run and
                    dep["wave"] == wave and dep["pod"] == pod and dep["mode"] == "azure" and
                    dep["provisioningState"] == "Succeeded" and len(dep["vms"]) == 3 and
                    all(vm["size"] for vm in dep["vms"]) and dep["disks"] and dep["subscription"],
                    "invalid deployment receipt")
            if wave in RECOVERY:
                from deployment import verify_inventory
                verify_inventory(dep, dep["parameters"])
                loaders[pod] = dep["sourceVm"]["vmId"]
            inventory = dep["disks"]
            if any(not d.get("sizeGiB") or not d.get("mbps") or not d.get("iops") for d in inventory):
                observed = read(folder / (pod + "-inventory.json"))
                require(observed.pop("receiptSHA256") == checksum(observed) and
                        (observed["runId"], observed["pod"], observed["wave"], observed["deploymentSHA256"]) ==
                        (run, pod, wave, checksum(dep)), "unbound inventory")
                inventory = observed["disks"]
            hardware[pod] = {"region": dep["location"], "maxRU": dep["cosmosMaxAutoscaleThroughput"]}
            for role in ("sourceVm", "targetPg18Vm", "targetPg19Vm"):
                vm = dep[role]
                matches = [d for d in inventory if d["id"].lower() == vm["dataDiskId"].lower()]
                require(len(matches) == 1 and all(matches[0][k] > 0 for k in ("sizeGiB", "iops", "mbps"))
                        and matches[0]["vm"].lower() == vm["vmId"].lower(), "disk inventory mismatch")
                sizes = [v["size"] for v in dep["vms"] if v["id"].lower() == vm["vmId"].lower()]
                require(len(sizes) == 1, "VM not in inventory")
                hardware[pod][role] = dict(size=sizes[0], **{k: matches[0][k] for k in ("iops", "sizeGiB", "mbps")})
            start, end = (datetime.datetime.fromisoformat(dep[k].replace("Z", "+00:00")).timestamp()
                          for k in ["startedAt", "completedAt"])
            require(0 < dep["durationMs"] and abs((end-start)*1000-dep["durationMs"]) < 1000 and
                    dep["deploymentName"].startswith(pod + "-" + wave + "-"), "deployment time/identity")
    for name in sorted(expected):
        rec = read(folder / (name + "-receipt.json"))
        require(rec.pop("receiptSHA256") == checksum(rec), "receipt checksum " + name)
        require(rec["routeId"] == name, "wrong filename")
        rows.append(validate(folder / name, run, wave, rec))
        if wave in COSMOS_DRILLS:
            require(read(folder/name/"live.json")["deployment"] == checksum(dep), "wrong Cosmos deployment")
        if rec.get("faultDriver") == "azure-v1" and rec["scenario"].endswith("F4"):
            require(read(folder/name/"F4-request.json")["vmId"] == loaders[rec["pod"]], "wrong reboot VM")
        if wave != "wave0":
            rows[-1]["hardware"] = hardware[rec["pod"]]
        require(wave == "wave0" or rows[-1]["metrics"], "missing Azure telemetry")
        versions.add((rec["revision"], rec["binaries"]["cli"], rec["binaries"]["sim"], rec["format"]))
    require(len(versions) == 1, "mixed revisions, binaries or receipt formats")
    if wave in ("drill-a", "drill-c"):
        resumes = [read(folder/n/"F4-ready.json") for n in expected if n.endswith("F4")]
        for key in ("afterBoot", "invocation"):
            require(len({r[key] for r in resumes}) == len(resumes), "duplicate reboot evidence")
    classify_execution(rows)
    if wave == "drill-geo":
        from geo_cosmos import verify_transition
        verify_transition(folder, rows)
    if wave == "drill-live":
        require(all(row["targetExecution"] == "solo" for row in rows), "overlapping live trials")
    return rows


def distribution(values):
    return dict(count=len(values), median=statistics.median(values), min=min(values), max=max(values))


def trial_summary(group, performance):
    """A skipped phase has no sample. Keep the sample size beside each median."""
    first = group[0]
    require(all((row["routeId"], row["format"]) == (first["routeId"], first["format"])
                for row in group), "different routes or receipt formats")
    require(all(row["targetExecution"] == first["targetExecution"] for row in group),
            "mixed solo and parallel trials for " + first["routeId"])
    if performance:
        require(first["format"] == 4, "performance comparisons require v4 telemetry")
        require(first["targetExecution"] == "solo",
                "performance comparisons require solo targets for " + first["routeId"])
        require(len({(x["revision"], x["platform"], checksum(x["binaries"]), checksum(x.get("hardware")),
                      x["workers"], x["batchRows"]) for x in group}) == 1, "different performance trial conditions")
        settings = set()
        for row in group:
            for stage, pg in row["postgres"].items():
                require(not pg["settingsChanged"] and all(pg["settings"][k] == "on" for k in target_stats.TRACKING),
                        "changed settings or disabled PostgreSQL tracking")
                require(pg["settings"]["wal_compression"] == "zstd", "expected wal_compression=zstd")
                trace = row["activity"][stage]
                if trace["endNs"] - trace["startNs"] >= activity.INTERVAL_NS:
                    require(None not in trace["sourceCPU"].values(), "missing source CPU or PSI")
                settings.add(checksum(pg["settings"]))
                if stage in row["phaseMs"]:
                    require(None not in pg["delta"].values(), "PostgreSQL counters reset during " + stage)
        require(len(settings) == 1, "different PostgreSQL settings")
    phases = {}
    for row in group:
        for stage, times in row["phaseMs"].items():
            for key, duration in times.items():
                phases.setdefault(stage, {}).setdefault(key, []).append(duration)
    return dict(routeId=first["routeId"], targetExecution=first["targetExecution"],
                stageMs={s: distribution([x["stageMs"][s] for x in group]) for s in first["stageMs"]},
                phaseMs={s: {k: distribution(v) for k, v in data.items()} for s, data in phases.items()})


def interval(d):
    return f"{d['median']:.3f} [{d['min']:.3f}, {d['max']:.3f}]"


def markdown(summary):
    md = ["# " + summary["wave"] + " · " + ", ".join(summary["runIds"]), "",
          "Durations in ms, median [min, max].", "",
          "|Route|Target execution|Load or resume|Verify|Peak RSS (bytes)|", "|---|---|---:|---:|---:|"]
    groups = {g[0]["routeId"]: g for g in zip(*summary["trials"])}
    coverage = summary["coverage"]
    md.insert(2, f"Validated {coverage['validated']} routes per trial. "
                 f"Timing distributions cover {coverage['clean']} clean and "
                 f"{coverage['recovered']} recovery routes. "
                 f"{coverage['recoveryOnly']} reboot routes are reported separately.\n")
    if summary["scope"] == "clean-only":
        md.insert(2, "**Clean routes only. Recovery was not evaluated.**\\n")
    for row in summary["distributions"]:
        group = groups[row["routeId"]]
        times = row["stageMs"]
        md.append(f"|{row['routeId']}|{row['targetExecution']}|{interval(times.get('load') or times['resume'])}|"
                  f"{interval(times['verify'])}|{max(x['peakRSSBytes'] for x in group)}|")
    if summary["recoveryOnly"]:
        md.extend(["", "## Recovery only (excluded from performance)", "",
                   "The gap spans the last pre-reboot activity sample through the post-boot checkpoint. "
                   "It includes reconnection and readiness checks. Resource peaks cover sampled windows only.", "",
                   "|Run|Route|Pre-reboot sample window (ns UTC)|Gap ms|Resume ms|", "|---|---|---|---:|---:|"])
        for item in summary["recoveryOnly"]:
            for run, obs in zip(summary["runIds"], item["observations"]):
                md.append(f"|{run}|{item['routeId']}|{obs['startNs']}–{obs['endNs']}|"
                          f"{obs['gapMs']}|{obs['resumeMs']:.3f}|")
    if not summary["distributions"] or not summary["distributions"][0]["phaseMs"]:
        return md
    md.extend(["", "## CLI phase durations", "", "|Route|Stage|Phase|Samples|ms, median [min, max]|",
               "|---|---|---|---:|---:|"])
    for row in summary["distributions"]:
        for stage, phases in row["phaseMs"].items():
            for name, d in phases.items():
                md.append(f"|{row['routeId']}|{stage}|{name}|{d['count']}|{interval(d)}|")
    md.extend(["", "## PostgreSQL observations", "",
               "WAL and checkpoints cover the target instance. A dash indicates a counter reset.", "",
               "|Run|Route|Stage|WAL bytes Δ|Requested checkpoints Δ|DB temp bytes Δ|edge_map changes since ANALYZE|",
               "|---|---|---|---:|---:|---:|---:|"])
    for run, rows in zip(summary["runIds"], summary["trials"]):
        for row in rows:
            for stage, pg in row["postgres"].items():
                delta = pg["delta"]
                md.append(f"|{run}|{row['routeId']}|{stage}|{(delta['wal'] or {}).get('wal_bytes', '-')}|"
                          f"{(delta['checkpointer'] or {}).get('num_requested', '-')}|"
                          f"{(delta['database'] or {}).get('temp_bytes', '-')}|"
                          f"{pg['tables']['edge_map']['n_mod_since_analyze']}|")
    if summary["trials"][0][0]["format"] == 4:
        md.extend(["", "## Loader VM and target activity", "",
                   "CPU percentages cover the shared host. A dash means unavailable. "
                   "VACUUM columns count samples, not operations.", "",
                   "|Run|Route|Stage|Busy %|CPU pressure %|I/O wait %|WAL compression|"
                   "Checkpoints done Δ|Samples|VACUUM|Autovacuum|VACUUM lock wait|",
                   "|---|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|"])
        for run, rows in zip(summary["runIds"], summary["trials"]):
            for row in rows:
                for stage, trace in row["activity"].items():
                    pg = row["postgres"][stage]
                    values = [trace["sourceCPU"][k] for k in ("busyPct", "pressurePct", "ioWaitPct")]
                    cpu = "|".join("-" if v is None else f"{v:.2f}" for v in values)
                    done = (pg["delta"]["checkpointer"] or {}).get("num_done", "-")
                    md.append(f"|{run}|{row['routeId']}|{stage}|{cpu}|{pg['settings']['wal_compression']}|"
                              f"{done}|{trace['samples']}|{trace['vacuumSamples']}|"
                              f"{trace['autovacuumSamples']}|{trace['vacuumLockSamples']}|")
    return md


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--wave", choices=WAVES, required=True)
    parser.add_argument("--run-id", default=os.getenv("PRODSIM_RUN_ID"))
    parser.add_argument("--results-dir", type=Path)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--output-json", type=Path)
    parser.add_argument("--output-md", type=Path)
    parser.add_argument("--clean-only", action="store_true", help="Require exactly the clean subset for diagnostics")
    parser.add_argument("--performance", action="store_true",
                        help="Require solo targets, platform telemetry, the 2 GiB budget and repeated trials")
    parser.add_argument("--compare-run", action="append", default=[])
    args = parser.parse_args()
    require(args.run_id, "provide --run-id or PRODSIM_RUN_ID")
    root = Path(os.getenv("RESULTS_ROOT", Path(__file__).resolve().parents[1] / "results")) / "runs"
    if args.manifest:
        m = read(args.manifest)
        require(m["rootSha256"] == ROOTS[m["plan"]["phase"]]["fixture"], "fixture hash")
    runs = [args.run_id] + args.compare_run
    require(len(set(runs)) == len(runs), "duplicate trial")
    require(not args.clean_only or args.wave not in DRILLS, "a drill must include all faults")
    require(not args.performance or args.wave not in COSMOS_DRILLS, "live faults are not performance trials")
    trials = []
    for i, run in enumerate(runs):
        identity(run, args.wave, "")
        folder = args.results_dir if i == 0 and args.results_dir else root / run / args.wave
        trials.append(collect(folder, args.wave, run, args.clean_only))
    if args.performance:
        require(args.wave not in DRILLS, "rehearsals are excluded from performance comparisons")
        require(len(trials) >= 2, "performance comparisons need repeated independent runs")
        for rows in trials:
            for row in rows:
                metric = row["metrics"]
                require(metric and metric.get("rebootSampled") is ("F4" in row["stageMs"])
                        and max(row["peakRSSBytes"], metric["loaderPeakBytes"]) < 2**31,
                        "missing telemetry or memory budget exceeded")
    summary = dict(performanceChecked=args.performance, wave=args.wave, runIds=runs, trials=trials,
                   status="PASS", distributions=[], recoveryOnly=[],
                   scope="clean-only" if args.clean_only else "full")
    for group in zip(*trials):
        result = trial_summary(group, args.performance)
        if "F4" in result["stageMs"]:
            observations = []
            for row in group:
                trace = row["activity"].get("F4", {})
                if args.performance:
                    require(row.get("rebootGapMs") and row["rebootGapMs"] > 0 and
                            row["stageMs"]["F4"] >= row["rebootGapMs"], "missing reboot sampling window")
                observations.append(dict(startNs=trace.get("startNs"), endNs=trace.get("endNs"),
                                         gapMs=row.get("rebootGapMs"), resumeMs=row["stageMs"]["resume"]))
            summary["recoveryOnly"].append(dict(routeId=result["routeId"], reason="F4", observations=observations))
        else:
            summary["distributions"].append(result)
    recovered = sum("-fault-" in x["routeId"] for x in summary["distributions"])
    summary["coverage"] = dict(validated=len(trials[0]), clean=len(summary["distributions"])-recovered,
                               recovered=recovered, recoveryOnly=len(summary["recoveryOnly"]))
    md = markdown(summary)
    summary["summarySHA256"] = checksum(summary)
    if args.output_json:
        save(args.output_json, summary)
    if args.output_md:
        with args.output_md.open("x") as f:
            f.write("\n".join(md) + "\n")
    print("\n".join(md))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError) as exc:
        sys.exit(f"INCOMPLETE: {exc}")
