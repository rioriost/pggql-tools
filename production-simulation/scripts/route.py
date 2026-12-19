#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""One isolated attempt. Never reuses reports, including on a failed attempt."""
import argparse
import json
import os
from pathlib import Path
import platform
import shutil
import select
from contextlib import contextmanager, nullcontext
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit, unquote, parse_qsl

import activity
from azure_metrics import disk_sample
from target_stats import snapshot
from evidence import (COSMOS_DRILLS, GEO_SCENARIOS, LIVE_SCENARIOS, RECOVERY, ROOTS, WAVES, SOURCES, checksum, file_sha, identity, read, require, route,
                      save, scenarios, sha, threshold_rows, validate)


def pg_env():
    uri = urlsplit(os.environ["PGGQL_TARGET_DSN"])
    require(uri.scheme in ("postgres", "postgresql"), "target must be a PostgreSQL URL")
    env = dict(os.environ, PGHOST=uri.hostname or "", PGPORT=str(uri.port or 5432),
               PGDATABASE=unquote(uri.path.lstrip("/")), PGCONNECT_TIMEOUT="10")
    if uri.username:
        env["PGUSER"] = unquote(uri.username)
    if uri.password:
        env["PGPASSWORD"] = unquote(uri.password)
    for key, value in parse_qsl(uri.query):
        if key in ("sslmode", "sslrootcert", "sslcert", "sslkey", "gssencmode"):
            env["PG" + key.upper()] = value
    return env


def sql(query):
    return subprocess.check_output(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", query],
        env=pg_env(),
        timeout=30, text=True).strip()


def counts_sql(job):
    return f"""SELECT coalesce(sum(row_count) FILTER(WHERE phase='NODES'),0),
                     coalesce(sum(row_count) FILTER(WHERE phase='EDGES'),0)
                     FROM pgt_meta.batch_log WHERE job_id='{job}'"""


def checkpoint(job):
    return list(map(int, sql(counts_sql(job)).split("|")))


def record_checkpoint(proof, rec):
    job = rec["jobId"]
    proof["committed"] = checkpoint(job)
    if rec.get("wave") != "drill-c":
        return
    # P0 faults fire during the edge phase. Parallel workers can commit past
    # the contiguous watermark. Capture the actual cursor before resume, never
    # the underlying continuation tokens or document IDs.
    proof["edgePosition"] = json.loads(sql(f"""
        SELECT json_build_object('batch', last_edge_batch,
                                 'consumed', last_edge_cursor #> '{{token,consumed}}',
                                 'pageLen', last_edge_cursor #> '{{token,pageLen}}',
                                 'mappingIndex', last_edge_cursor #> '{{token,mappingIndex}}')
        FROM pgt_meta.migration_job WHERE job_id='{job}'
    """))


@contextmanager
def progress_reader(job):
    # Use a single independent session. Starting psql for each sample can
    # take longer than the entire fault window for a tiny fixture.
    with subprocess.Popen(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], env=pg_env(),
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as conn:
        def query(q):
            conn.stdin.write(q + ";\n")
            conn.stdin.flush()
            require(select.select([conn.stdout], [], [], 30)[0], "checkpoint probe timeout")
            line = conn.stdout.readline()
            require(line, "checkpoint probe failed")
            return line.strip()

        try:
            exists = "SELECT to_regclass('pgt_meta.batch_log') IS NOT NULL"
            ready = query(exists) == "t"

            def read_count():
                nonlocal ready
                if not ready:
                    ready = query(exists) == "t"
                    return 0
                return sum(map(int, query(counts_sql(job)).split("|")))
            yield read_count
        finally:
            conn.terminate()


def tmp_bytes(path):
    size = 0
    for f in path.rglob("*"):
        try:
            size += f.stat().st_blocks * 512
        except FileNotFoundError:
            pass
    return size


def boot():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def measure(directory, stage, cmd, env, probe=None, monitor=None, group=None):
    start, tick = time.time_ns(), time.monotonic_ns()
    tmp = Path(env["PGGQL_TEMP_DIR"])
    peak = 0
    deadline = time.monotonic() + int(os.getenv("PRODSIM_STAGE_TIMEOUT", "86400"))
    disk = disk_sample() if env.get("PRODSIM_AZURE_METRICS") else None
    if monitor:
        monitor.start()
    with (directory / (stage + ".json")).open("xb") as out:
        with subprocess.Popen(cmd, stdout=out, env=env, group=group) as proc:
            try:
                while True:
                    pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
                    if pid:
                        proc.returncode = os.waitstatus_to_exitcode(status)
                        break
                    if monitor:
                        monitor.poll()
                    require(time.monotonic() < deadline, stage + " timed out")
                    peak = max(peak, tmp_bytes(tmp))
                    if probe:
                        probe(proc, disk, peak)
                    time.sleep(0.003 if probe else 0.01)
            except BaseException:
                proc.kill()
                raise
    if monitor:
        monitor.finish()
    record = dict(stage=stage, startNs=start, endNs=time.time_ns(), durationNs=time.monotonic_ns()-tick,
                  peakRSSBytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                  peakTempBytes=peak, blockInputs=usage.ru_inblock, blockOutputs=usage.ru_oublock)
    if disk:
        record.update(diskStart=disk, diskEnd=disk_sample())
    return proc.returncode, record


def interrupt(d, rec, command, cmd, event, index, env):
    job = rec["jobId"]
    total = ROOTS[rec["scale"]]["rows"]
    threshold = threshold_rows(total, event)
    proof = dict(event=event, jobId=job, planHash=rec["planHash"], command=command)
    driver = os.environ.get("PRODSIM_FAULT_DRIVER")
    require(event == "F1" or driver, "external outage/reboot driver required")
    deadline = time.monotonic() + int(os.getenv("PRODSIM_FAULT_TIMEOUT", "86400"))

    next_sample = 0.0
    def probe(proc, disk, peak):
        nonlocal next_sample
        require(time.monotonic() < deadline, "fault not observed in time")
        if "observed" in proof:
            return
        if time.monotonic() < next_sample:
            return
        next_sample = time.monotonic() + (0.25 if total > 1000000 else 0)
        count = read_count()
        if count < threshold:
            return
        require(count < total, "load completed before interruption")
        require(count <= threshold + max(1, total // 10), f"missed fault window at {count}/{total}")
        proof["observed"] = count
        # The probe session cannot survive an F3 outage or the loader's F4 reboot.
        monitor.finish()
        if event == "F1":
            proc.kill()
            return
        if event == "F4":
            proof["beforeBoot"] = boot()
            partial = {}
            if disk:
                status = Path(f"/proc/{proc.pid}/status").read_text().splitlines()
                rss = next(int(line.split()[1])*1024 for line in status if line.startswith("VmHWM:"))
                partial = dict(diskStart=disk, diskEnd=disk_sample(), peakRSSBytes=rss, peakTempBytes=peak)
            save(d / "pending.json", dict(receipt=rec, proof=proof, startNs=rec["faultStartNs"],
                                         partial=partial, inputs={k: file_sha(d/k) for k in
                                         ("manifest.json", "plan.json", "config.yaml")}))
        # The site driver must observe the specified outage, restore service and
        # supply a probe result. Never restart arbitrary infrastructure by name.
        raw = subprocess.check_output([driver, event, rec["runId"], rec["source"], rec["target"], job],
                                      timeout=900, text=True, env=env)
        if event == "F4":
            # A reboot command can return before system shutdown starts.
            time.sleep(120)
            raise ValueError("loader did not reboot")
        obs = json.loads(raw)
        require(obs["jobId"] == job and obs["unavailable"] is True, "missing service outage")
        if Path(driver).name == "azure_fault.py":
            require(obs["runId"] == rec["runId"] and obs["event"] == event and obs["restored"] is True,
                    "invalid outage proof")
            save(d / (event + "-outage.json"), obs)
            proof["method"] = obs["method"]
        proof.update(service=obs["service"], unavailable=obs["unavailable"], downMs=obs["downMs"])

    if event == "F2" and Path(driver).name == "azure_fault.py" and rec["source"] in ("csv", "cosmos", "gremlin"):
        env = dict(env, PRODSIM_F2_JOB=job)
    save(d / f"{event}-pg-before.json", snapshot(sql, rec, event, "before"))
    with progress_reader(job) as read_count, activity.record(d, rec, event, pg_env()) as monitor:
        rec["faultStartNs"] = time.time_ns()
        rc, stats = measure(d, event + "-attempt", cmd, env, probe, monitor)
    require(rc != 0 and "observed" in proof, "initial attempt did not encounter the requested fault")
    # Wait out all commits from the stopped worker sessions before measuring
    # the remainder. The next load advances this same fencing epoch.
    require(sql(f"SELECT 1 FROM pgt_meta.graph_owner WHERE job_id='{job}' FOR UPDATE") == "1",
            "missing fenced checkpoint")
    stats["stage"] = event
    rec["stages"].append(stats)
    proof.update(exit=rc)
    record_checkpoint(proof, rec)
    save(d / (event + ".json"), proof)
    save(d / f"{event}-pg-after.json", snapshot(sql, rec, event, "after"))


def finish_reboot(d, job):
    pending = read(d / "pending.json")
    proof, rec = pending["proof"], pending["receipt"]
    require(rec["jobId"] == job and proof["beforeBoot"] != boot(), "no reboot since checkpoint")
    marker = d / "F4.json"
    if marker.exists():
        observed = read(marker)
        require(observed["afterBoot"] == boot() and all(observed[k] == v for k, v in proof.items()),
                "unexpected reboot or changed F4 proof")
        end = observed.get("observedNs", marker.stat().st_mtime_ns)
    else:
        record_checkpoint(proof, rec)
        proof.update(afterBoot=boot(), observedNs=time.time_ns())
        save(marker, proof)
        end = proof["observedNs"]
    partial = pending["partial"] or dict(peakRSSBytes=None, peakTempBytes=None)
    rec["stages"].append(dict(stage="F4", startNs=pending["startNs"], endNs=end,
                              durationNs=end-pending["startNs"], **partial))
    if not (d / "F4-pg-after.json").exists():
        save(d / "F4-pg-after.json", snapshot(sql, rec, "F4", "after"))
    return rec


def verify_fixture(d, fixture, scale):
    pending = read(d / "pending.json")
    for name in ("plan.json", "config.yaml", "manifest.json"):
        require(file_sha(d/name) == pending["inputs"][name], "changed reboot input " + name)
    manifest = read(fixture / "manifest.json")
    require(manifest == read(d / "manifest.json") and manifest["rootSha256"] == ROOTS[scale]["fixture"]
            and manifest["files"], "changed fixture manifest")
    for item in manifest["files"]:
        path = fixture / item["path"]
        require(path.resolve().is_relative_to(fixture.resolve()) and path.stat().st_size == item["bytes"]
                and file_sha(path) == item["sha256"], "changed fixture file")


def recover_stage(d, rec, key):
    journal = d / (key + "-completed.json")
    if not journal.exists():
        return False
    saved = read(journal)
    require(saved["prefix"] == checksum(rec) and saved["metrics"]["stage"] == key and
            all(Path(k).name == k and file_sha(d/k) == v for k, v in saved["files"].items()),
            "changed completed stage " + key)
    rec["stages"].append(saved["metrics"])
    return True


def execute(a, tmp):
    run, wave = os.environ["PRODSIM_RUN_ID"], a.wave
    fault = scenarios(a.scale, a.source, a.target, wave) if a.scenario == "auto" else a.scenario
    live = wave in COSMOS_DRILLS
    require((fault in COSMOS_DRILLS[wave]) if live else fault not in LIVE_SCENARIOS + GEO_SCENARIOS,
            "live scenarios require the dedicated wave")
    name = route(a.pod, a.scale, a.source, a.target, fault)
    job, graph = identity(run, wave, name)
    folder = Path(os.environ["RESULTS_ROOT"]) / "runs" / run / wave
    d = folder / name
    cli, sim = os.environ["PGGQL_TOOLS_BIN"], os.environ["PGGQL_SIM_BIN"]
    plan, cfg = d / "plan.json", d / "config.yaml"
    env = dict(os.environ, TMPDIR=tmp, PGGQL_TEMP_DIR=tmp)
    env["PRODSIM_ROUTE_DIR"] = str(d)
    env.pop("PRODSIM_F2_JOB", None)
    env.pop("PGGQL_COSMOS_RU_LOG", None)
    if Path(env.get("PRODSIM_METRICS_DRIVER", "")).name == "azure_metrics.py":
        env["PRODSIM_AZURE_METRICS"] = "1"
        if a.source in ("cosmos", "gremlin"):
            env["PGGQL_COSMOS_RU_LOG"] = str(d / "charges.txt")
    env.pop("PGGQL_COSMOS_INJECT_429_COUNT", None)
    env.pop("PGGQL_COSMOS_429_LOG", None)
    env.pop("PGGQL_COSMOS_RETRY_LOG", None)
    if fault and a.scale == "tiny":
        env["PGGQL_WRITER_WORKERS"] = "1"
    hashes = {"cli": sha(Path(cli).read_bytes()), "sim": sha(Path(sim).read_bytes())}
    if a.continue_reboot:
        require(fault.endswith("F4"), "not a reboot scenario")
        require(hashes == read(d / "pending.json")["receipt"]["binaries"], "binaries changed during reboot")
        revision = read(d / "pending.json")["receipt"]["revision"]
        require(revision == os.getenv("PRODSIM_REVISION", revision), "reboot revision changed")
        verify_fixture(d, a.fixture, a.scale)
        rec = finish_reboot(d, job)
    else:
        d.mkdir(parents=True)
        shutil.copyfile(a.fixture / "manifest.json", d / "manifest.json")
        require(read(d / "manifest.json")["rootSha256"] == ROOTS[a.scale]["fixture"], "fixture mismatch")
        revision = os.getenv("PRODSIM_REVISION") or subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=Path(__file__).parent, text=True).strip()
        version, ext, sync_commit, codec = sql(
            "SELECT current_setting('server_version_num')::int/10000,extversion,"
            "current_setting('synchronous_commit'), current_setting('wal_compression') "
            "FROM pg_extension WHERE extname='pg_gql'").split("|")
        require(sync_commit == "on", "target must use synchronous_commit=on")
        require(codec == "zstd", "target must use wal_compression=zstd")
        require(version == a.target[2:] and ext == "1.0.0", "unexpected PostgreSQL or pg_gql version")
        rec = dict(format=4, runId=run, routeId=name, wave=wave, pod=a.pod, scale=a.scale, source=a.source,
                   targetExecution="parallel" if a.parallel_targets else "solo",
                   target=a.target, scenario=fault, targetGraph=graph, jobId=job, serverVersion=int(version),
                   extensionVersion=ext, synchronousCommit=sync_commit, cache="disabled", revision=revision, platform=platform.platform(),
                   workers=env.get("PGGQL_WRITER_WORKERS", "auto"), binaries=hashes, stages=[],
                   fixtureMs=os.getenv("PRODSIM_FIXTURE_MS"), seedMs=os.getenv("PRODSIM_SEED_MS"),
                   startNs=time.time_ns())

    def stage(key, args, stage_env=env):
        if a.continue_reboot and recover_stage(d, rec, key):
            return
        sample = key in ("load", "resume", "replay", "verify")
        if sample:
            save(d / f"{key}-pg-before.json", snapshot(sql, rec, key, "before"))
        with (activity.record(d, rec, key, pg_env()) if sample else nullcontext()) as monitor:
            if live and key == "load":
                from live_cosmos import exercise
                stage_env = dict(stage_env, PGGQL_COSMOS_RETRY_LOG=str(d/"pages.jsonl"))
                with progress_reader(job) as progress, exercise(d, rec, progress) as cut:
                    rc, metrics = measure(d, key, args, stage_env, monitor=monitor,
                                          group=cut.gid if cut else None, probe=cut.poll if cut else None)
            else:
                rc, metrics = measure(d, key, args, stage_env, monitor=monitor)
        if sample:
            save(d / f"{key}-pg-after.json", snapshot(sql, rec, key, "after"))
        require(rc == 0, f"{name} {key} failed with {rc}")
        if a.continue_reboot:
            files = {p.name: file_sha(p) for p in d.iterdir()
                     if p.name == key + ".json" or p.name.startswith(key + "-")}
            save(d / (key + "-completed.json"), dict(prefix=checksum(rec), metrics=metrics, files=files))
        rec["stages"].append(metrics)

    def command(op):
        return [cli, op, "--plan", str(plan), "--job", job]

    if not a.continue_reboot:
        batch = 1 if fault and a.scale == "tiny" else a.batch
        args = [sim, "gen-config", "--source", a.source, "--fixture-dir", str(a.fixture),
                "--graph", graph, "--batch-rows", str(batch), "--out", str(cfg)]
        if a.source in ("cosmos", "gremlin"):
            containers = env.get("COSMOS_" + ("NOSQL" if a.source == "cosmos" else "GREMLIN") + "_CONTAINERS")
            if containers:
                args.extend(["--cosmos-container", containers])
            args.extend(["--source-database", env.get("PGGQL_COSMOS_DATABASE", "sim_cosmos_db")])
        stage("config", args)
        stage("plan-report", [cli, "plan", "--config", str(cfg), "--out", str(plan)])
        rec["stages"][-1]["stage"] = "plan"
        rec["planHash"] = read(plan)["planHash"]
        if Path(env.get("PRODSIM_FAULT_DRIVER", "")).name == "azure_fault.py":
            rec["faultDriver"] = "azure-v1"
        if fault == "region":
            from geo_cosmos import verify_replica
            verify_replica(cli, cfg, d, env, rec)
        if fault and not live and fault != "429":
            for i, event in enumerate(fault.split("+")):
                op = "resume" if i else "load"
                interrupt(d, rec, op, command(op), event, i, env)
        else:
            load_env = env.copy()
            if fault == "429":
                rec["injections"] = 3
                load_env.update(PGGQL_COSMOS_INJECT_429_COUNT="3", PGGQL_COSMOS_429_LOG=str(d/"429.jsonl"))
            stage("load", command("load"), load_env)
            stage("replay", command("resume"))
    if fault and not live and fault != "429":
        stage("resume", command("resume"))
        if wave in RECOVERY:
            stage("replay", command("resume"))
    for op in ("verify", "publish", "status"):
        stage(op, command(op))
    stage("rangedigest", [sim, "rangedigest", "compare", "--fixture", str(a.fixture),
                          "--graph", graph, "--source", a.source, "--job-id", job])
    end = d / "finished.json"
    if a.continue_reboot and not end.exists():
        save(end, dict(endNs=time.time_ns(), prefix=checksum(rec)))
    if a.continue_reboot:
        require(read(end)["prefix"] == checksum(rec), "changed completion state")
    rec.update(endNs=read(end)["endNs"] if a.continue_reboot else time.time_ns(), status="PASS")
    if env.get("PRODSIM_METRICS_DRIVER"):
        metrics = subprocess.check_output([env["PRODSIM_METRICS_DRIVER"], run, job, a.source, a.target,
                                          str(rec["startNs"]), str(rec["endNs"])], timeout=600, text=True,
                                          env=env, input=json.dumps(rec))
        if a.continue_reboot and (d / "metrics.json").exists():
            require(read(d / "metrics.json") == json.loads(metrics), "changed metrics")
        else:
            save(d / "metrics.json", json.loads(metrics))
    rec["files"] = {p.name: file_sha(p) for p in d.iterdir()}
    validate(d, run, wave, rec)
    rec["receiptSHA256"] = checksum(rec)
    path = folder / (name + "-receipt.json")
    save(path, rec)
    if a.output:
        save(a.output, rec)
    print(path)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--wave", choices=WAVES, required=True)
    p.add_argument("--pod", choices=[*SOURCES, "local"], required=True)
    p.add_argument("--source", choices=sum(SOURCES.values(), ()), required=True)
    p.add_argument("--scale", choices=ROOTS, required=True)
    p.add_argument("--target", choices=("pg18", "pg19"), required=True)
    p.add_argument("--parallel-targets", action="store_true", help="Mark a concurrent diagnostic pair")
    p.add_argument("--fixture", type=Path, required=True)
    p.add_argument("--batch", type=int, default=5000)
    p.add_argument("--scenario", default="", choices=("", "auto", "F1", "F2", "F3", "F4", "F1+F2", "F3+F4", "429", *LIVE_SCENARIOS, *GEO_SCENARIOS))
    p.add_argument("--continue-reboot", action="store_true")
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    with tempfile.TemporaryDirectory(prefix="pggql-") as tmp:
        execute(a, tmp)


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, ValueError, subprocess.SubprocessError) as err:
        sys.exit(f"INCOMPLETE: {err}")
