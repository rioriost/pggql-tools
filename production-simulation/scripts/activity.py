# SPDX-License-Identifier: MIT
"""Bounded, read-only sampling on the loader VM and its PostgreSQL target."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time
import uuid

from target_stats import IDENTITY, TABLES

INTERVAL_NS = 250_000_000
TICKS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")


def cpu_sample(proc=Path("/proc")):
    if sys.platform != "linux":
        return None
    # guest and guest_nice are already included in user and nice.
    with (proc / "stat").open() as f:
        fields = f.readline().split()
    if fields[0] != "cpu" or len(fields) < 9:
        raise ValueError("invalid /proc/stat")
    pressure = None
    try:
        for line in (proc / "pressure/cpu").read_text().splitlines():
            if line.startswith("some "):
                pressure = int(dict(item.split("=") for item in line.split()[1:])["total"])
    except (FileNotFoundError, PermissionError):
        pass  # PSI can be disabled on the running kernel.
    return dict(ticks=dict(zip(TICKS, map(int, fields[1:9]))), someUs=pressure)


def cpu_rates(a, b, elapsed_ns, read_ns=0):
    result = dict(busyPct=None, ioWaitPct=None, stealPct=None, pressurePct=None)
    if not a or not b:
        return result
    diff = {k: b["ticks"][k] - a["ticks"][k] for k in TICKS}
    total = sum(diff.values())
    if total > 0 and min(diff.values()) >= 0:
        idle, io, steal = (diff[k] for k in ("idle", "iowait", "steal"))
        result.update(busyPct=100 * (total-idle-io-steal) / total,
                      ioWaitPct=100 * io / total, stealPct=100 * steal / total)
    if None not in (a["someUs"], b["someUs"]):
        wait_ns = (b["someUs"] - a["someUs"]) * 1000
        # The counter is read between clock samples. Under sustained pressure
        # it can exceed the start-to-start interval by the final read latency.
        if 0 <= wait_ns <= elapsed_ns + read_ns:
            result["pressurePct"] = min(100, 100 * wait_ns / elapsed_ns)
    return result


def query(job):
    # Only emit built-in wait events, progress counters and fixed table names.
    schema = "pgt_mig_" + uuid.UUID(job).hex
    return f"""
    SELECT json_build_object(
      'databaseOid', (SELECT oid::bigint FROM pg_database WHERE datname=current_database()),
      'walInsertBytes', pg_current_wal_insert_lsn() - '0/0'::pg_lsn,
      'walFpi', w.wal_fpi, 'walBytes', w.wal_bytes,
      'timed', c.num_timed, 'requested', c.num_requested, 'done', c.num_done,
      'buffersWritten', c.buffers_written,
      'checkpointerWait', (SELECT wait_event FROM pg_stat_activity
                           WHERE backend_type='checkpointer' LIMIT 1),
      'vacuumLockWaiters', (SELECT count(*) FROM pg_stat_activity
          WHERE datname=current_database() AND state='active' AND wait_event_type='Lock'
            AND backend_type='client backend' AND ltrim(query) ILIKE 'vacuum%'),
      'vacuum', (SELECT coalesce(json_agg(json_build_object(
          'table', t.relname, 'automatic', a.backend_type='autovacuum worker',
          'phase', v.phase, 'total', v.heap_blks_total, 'scanned', v.heap_blks_scanned,
          'vacuumed', v.heap_blks_vacuumed, 'wait', a.wait_event)), '[]')
        FROM pg_stat_progress_vacuum v JOIN pg_stat_activity a USING(pid)
        JOIN pg_class t ON t.oid=v.relid JOIN pg_namespace n ON n.oid=t.relnamespace
        WHERE v.datname=current_database() AND
          ((n.nspname='pgt_meta' AND t.relname IN ('id_map','edge_map')) OR
           (n.nspname='{schema}' AND t.relname IN ('nodes','edges'))))
    ) FROM pg_stat_checkpointer c CROSS JOIN pg_stat_wal w;
    """.strip().encode() + b"\n"


class Recorder:
    """Allow one outstanding query. Never wait for SQL in the process/fault polling loop."""
    def __init__(self, output, conn, receipt, stage):
        self.output, self.conn = output, conn
        self.header = {k: receipt[k] for k in IDENTITY}
        self.header.update(stage=stage, intervalNs=INTERVAL_NS)
        self.sql = query(receipt["jobId"])
        self.buffer = bytearray()
        self.pending = None
        self.next_tick = 0
        self.count = 0
        self.closed = False

    def write(self, kind, **fields):
        obj = dict(kind=kind, sampleNs=time.time_ns(), tickNs=time.monotonic_ns(),
                   cpu=cpu_sample(), readEndNs=time.monotonic_ns(), **fields)
        self.output.write(json.dumps(obj, separators=(",", ":")) + "\n")

    def start(self):
        self.write("start", logicalCPUs=os.cpu_count(), **self.header)
        self.poll()

    def poll(self):
        if self.closed:
            return
        now = time.monotonic_ns()
        if self.pending is not None:
            data = self.conn.stdout.read(65536)
            if data == b"":
                raise ValueError("activity probe disconnected")
            if data:
                self.buffer.extend(data)
            if self.buffer.endswith(b"\n"):
                self.write("sample", pg=json.loads(self.buffer), requestTickNs=self.pending)
                self.buffer.clear()
                self.pending = None
                self.count += 1
            elif now - self.pending > 30_000_000_000:
                raise ValueError("activity probe timeout")
        if self.pending is None and now >= self.next_tick:
            self.pending = time.monotonic_ns()
            self.next_tick = self.pending + INTERVAL_NS
            self.conn.stdin.write(self.sql)
            self.conn.stdin.flush()

    def finish(self):
        if not self.closed:
            self.write("end", samples=self.count)
            self.output.flush()
            self.closed = True
            self.conn.terminate()


@contextmanager
def record(directory, receipt, stage, env):
    with (directory / (stage + "-activity.jsonl")).open("x") as output, subprocess.Popen(
            ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, env=env) as conn:
        try:
            monitor = Recorder(output, conn, receipt, stage)
            # Establish the session and check the query outside command timing.
            conn.stdin.write(monitor.sql)
            conn.stdin.flush()
            if not select.select([conn.stdout], [], [], 30)[0] or not conn.stdout.readline():
                raise ValueError("activity probe failed")
            os.set_blocking(conn.stdout.fileno(), False)
            yield monitor
        finally:
            if conn.poll() is None:
                conn.terminate()


def _uint(n):
    return type(n) is int and n >= 0


def _check_cpu(cpu):
    if cpu is not None and (set(cpu["ticks"]) != set(TICKS) or
                            not all(map(_uint, cpu["ticks"].values())) or
                            cpu["someUs"] is not None and not _uint(cpu["someUs"])):
        raise ValueError("invalid CPU counters")


def _check_pg(pg, database):
    counters = ("walInsertBytes", "walFpi", "walBytes", "timed", "requested", "done",
                "buffersWritten", "vacuumLockWaiters")
    if (pg["databaseOid"] != database or not all(_uint(pg[k]) for k in counters)
            or not isinstance(pg["checkpointerWait"], (str, type(None)))
            or not isinstance(pg["vacuum"], list)):
        raise ValueError("invalid PostgreSQL activity")
    for v in pg["vacuum"]:
        if (v["table"] not in TABLES or type(v["automatic"]) is not bool
                or not (isinstance(v["phase"], str) and v["phase"])
                or not isinstance(v["wait"], (str, type(None)))
                or not all(_uint(v[k]) for k in ("total", "scanned", "vacuumed"))
                or v["scanned"] > v["total"] or v["vacuumed"] > v["total"]):
            raise ValueError("invalid VACUUM progress")


def summarize(path, rec, stage, database):
    """Recompute the trial summary incrementally even for multi-hour loads."""
    count = manual = auto = locks = 0
    last = first = None
    max_gap = 0
    ended = False
    with path.open() as f:
        for line in f:
            row = json.loads(line)
            wall, tick = row["sampleNs"], row["tickNs"]
            if (ended or not line.endswith("\n") or not _uint(wall) or not _uint(tick)
                    or not _uint(row["readEndNs"]) or row["readEndNs"] < tick
                    or not stage["startNs"] <= wall <= stage["endNs"]):
                raise ValueError("activity outside stage")
            cpu = row["cpu"]
            _check_cpu(cpu)
            if first is None:
                if (row["kind"] != "start" or row["stage"] != stage["stage"]
                        or row["intervalNs"] != INTERVAL_NS or any(row[k] != rec[k] for k in IDENTITY)
                        or not _uint(row["logicalCPUs"]) or not row["logicalCPUs"]
                        or (cpu is None) != (not rec["platform"].startswith("Linux-"))):
                    raise ValueError("activity identity or CPU source")
                first = last = row
                continue
            if (wall < last["sampleNs"] or tick <= last["tickNs"] or tick < last["readEndNs"]
                    or (cpu is None) != (first["cpu"] is None)):
                raise ValueError("discontinuous activity")
            max_gap = max(max_gap, tick-last["tickNs"])
            if row["kind"] == "end":
                if row["samples"] != count:
                    raise ValueError("activity sample count")
                ended = True
            elif (row["kind"] == "sample" and _uint(row["requestTickNs"])
                  and last["readEndNs"] <= row["requestTickNs"] <= tick):
                pg = row["pg"]
                _check_pg(pg, database)
                count += 1
                manual += any(not v["automatic"] for v in pg["vacuum"])
                auto += any(v["automatic"] for v in pg["vacuum"])
                locks += pg["vacuumLockWaiters"] > 0
            else:
                raise ValueError("unexpected activity record")
            last = row
    if not ended:
        raise ValueError("incomplete activity")
    elapsed = last["tickNs"] - first["tickNs"]
    if (elapsed >= INTERVAL_NS and not count or
            last["readEndNs"] - first["tickNs"] > stage["endNs"] - stage["startNs"] + 100_000_000 or
            abs(elapsed - (last["sampleNs"]-first["sampleNs"])) > 100_000_000):
        raise ValueError("missing or inconsistent activity samples")
    return dict(samples=count, startNs=first["sampleNs"], endNs=last["sampleNs"],
                maxGapMs=max_gap / 1e6, logicalCPUs=first["logicalCPUs"],
                sourceCPU=cpu_rates(first["cpu"], last["cpu"], elapsed, last["readEndNs"]-last["tickNs"]),
                vacuumSamples=manual, autovacuumSamples=auto, vacuumLockSamples=locks)
