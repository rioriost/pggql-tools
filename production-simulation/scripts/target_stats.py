# SPDX-License-Identifier: MIT
"""Read-only target snapshots for PG18/19. Never record DSNs, queries or keys."""
import datetime
import json
import math
import time
import uuid


SETTINGS = (
    "server_version_num", "synchronous_commit", "shared_buffers", "work_mem",
    "maintenance_work_mem", "max_wal_size", "wal_compression", "checkpoint_timeout",
    "autovacuum", "default_statistics_target", "plan_cache_mode", "track_counts",
    "track_io_timing", "track_wal_io_timing", "log_min_duration_statement",
)
TRACKING = ("track_counts", "track_io_timing", "track_wal_io_timing")
IO = ("read_bytes", "write_bytes", "read_time", "write_time", "fsyncs", "fsync_time")
COUNTERS = {
    "database": ("blks_read", "blks_hit", "temp_files", "temp_bytes", "deadlocks",
                 "blk_read_time", "blk_write_time", "tup_inserted", "tup_updated", "tup_deleted"),
    "wal": ("wal_records", "wal_fpi", "wal_bytes", "wal_buffers_full"),
    "checkpointer": ("num_timed", "num_requested", "num_done", "buffers_written",
                     "write_time", "sync_time"),
    "relationIO": IO,
    "walIO": IO,
}
TABLE_COUNTERS = ("n_live_tup", "n_dead_tup", "n_mod_since_analyze", "n_tup_ins",
                  "seq_scan", "idx_scan", "analyze_count", "autoanalyze_count",
                  "vacuum_count", "autovacuum_count")
TABLES = {"id_map", "edge_map", "nodes", "edges"}
IDENTITY = ("runId", "jobId", "target", "planHash")


def _query(job):
    # Reconstruct the physical schema from the UUID, never interpolate a DSN or config.
    key = uuid.UUID(job)
    settings = ", ".join(f"'{k}', current_setting('{k}')" for k in SETTINGS)
    counters = []
    for name, columns in COUNTERS.items():
        if name.endswith("IO"):
            obj = "wal" if name == "walIO" else "relation"
            fields = ", ".join(f"sum({c}) as {c}" for c in columns)
            source = f"pg_stat_io WHERE object='{obj}'"
            reset = "max(stats_reset)"
        else:
            fields = ", ".join(columns)
            source = "pg_stat_" + name
            if name == "database":
                source += " WHERE datname=current_database()"
            reset = "stats_reset"
        counters.append(f"""'{name}', (SELECT row_to_json(c) FROM (
            SELECT {fields}, {reset} AS stats_reset FROM {source}
        ) c)""")
    return f"""
    SELECT json_build_object(
      'serverStart', pg_postmaster_start_time(),
      'databaseOid', (SELECT oid::bigint FROM pg_database WHERE datname=current_database()),
      'settings', json_build_object({settings}),
      {', '.join(counters)},
      'tables', (SELECT coalesce(json_object_agg(relname, t), '{{}}'::json) FROM (
        SELECT u.relname, {', '.join('u.'+c for c in TABLE_COUNTERS)},
               u.last_analyze, u.last_autoanalyze, u.last_vacuum, u.last_autovacuum, c.reltuples,
               split_part(trim(both '{{}}' from h.histogram_bounds::text), ',', -1)::bigint
                   AS id_histogram_upper,
               CASE WHEN u.schemaname='pgt_meta'
                    THEN '{key}'::uuid = ANY(s.most_common_vals::text::uuid[]) END AS job_in_mcv
        FROM pg_stat_user_tables u JOIN pg_class c ON c.oid=u.relid
        LEFT JOIN pg_stats s ON s.schemaname=u.schemaname AND s.tablename=u.relname
                            AND s.attname='job_id' AND NOT s.inherited
        LEFT JOIN pg_stats h ON h.schemaname=u.schemaname AND h.tablename=u.relname
                            AND NOT h.inherited AND h.attname=CASE u.relname
                              WHEN 'edge_map' THEN 'dst_edge_id'
                              WHEN 'id_map' THEN 'dst_node_id' ELSE 'id' END
        WHERE (u.schemaname='pgt_meta' AND u.relname IN ('id_map','edge_map'))
           OR (u.schemaname='pgt_mig_{key.hex}' AND u.relname IN ('nodes','edges'))
      ) t)
    )"""


def snapshot(sql, receipt, stage, point):
    data = json.loads(sql(_query(receipt["jobId"])))
    data.update({k: receipt[k] for k in IDENTITY}, stage=stage, point=point, sampleNs=time.time_ns())
    if receipt.get("format") == 4 and data["settings"]["wal_compression"] != "zstd":
        raise ValueError("target must use wal_compression=zstd")
    return data


def _number(x):
    return type(x) in (int, float) and math.isfinite(x) and x >= 0


def _timestamp(x):
    return isinstance(x, str) and datetime.datetime.fromisoformat(x).tzinfo is not None


def validate_snapshot(data, receipt, stage, point):
    if (any(data[k] != receipt[k] for k in IDENTITY) or
            (data["stage"], data["point"]) != (stage, point) or type(data["sampleNs"]) is not int):
        raise ValueError("PostgreSQL snapshot identity")
    settings = data["settings"]
    if receipt.get("format") == 4 and settings["wal_compression"] != "zstd":
        raise ValueError("target must use wal_compression=zstd")
    if (not all(isinstance(settings[k], str) and settings[k] for k in SETTINGS) or
            not all(settings[k] in ("on", "off") for k in TRACKING) or
            int(settings["server_version_num"]) // 10000 != receipt["serverVersion"] or
            settings["synchronous_commit"] != "on" or not _timestamp(data["serverStart"]) or
            type(data["databaseOid"]) is not int or data["databaseOid"] <= 0):
        raise ValueError("PostgreSQL server settings")
    for group, keys in COUNTERS.items():
        counters = data[group]
        if not all(_number(counters[k]) for k in keys):
            raise ValueError("invalid PostgreSQL counters " + group)
        if counters["stats_reset"] is not None and not _timestamp(counters["stats_reset"]):
            raise ValueError("invalid PostgreSQL reset time")
    tables = data["tables"]
    if not set(tables) <= TABLES or ((point == "after" or stage in ("verify", "replay")) and set(tables) != TABLES):
        raise ValueError("missing or unexpected PostgreSQL tables")
    for name, table in tables.items():
        if (table["relname"] != name or not all(_number(table[k]) for k in TABLE_COUNTERS)
                or not (_number(table["reltuples"]) or table["reltuples"] == -1)
                or type(table["id_histogram_upper"]) not in (int, type(None))
                or type(table["job_in_mcv"]) not in (bool, type(None))):
            raise ValueError("invalid PostgreSQL table statistics")
        times = ("last_analyze", "last_autoanalyze")
        if receipt.get("format") == 4:
            times += ("last_vacuum", "last_autovacuum")
        for k in times:
            if table[k] is not None and not _timestamp(table[k]):
                raise ValueError("invalid PostgreSQL maintenance time")


def deltas(before, after):
    """A restart, reset or falling counter invalidates the affected interval."""
    if before["databaseOid"] != after["databaseOid"]:
        raise ValueError("target database changed")
    changes = {}
    for group, keys in COUNTERS.items():
        a, b = before[group], after[group]
        if (before["serverStart"] != after["serverStart"] or a["stats_reset"] != b["stats_reset"]
                or any(b[k] < a[k] for k in keys)):
            changes[group] = None
            continue
        diff = changes[group] = {k: b[k] - a[k] for k in keys}
        if group in ("database", "relationIO", "walIO"):
            flag = "track_wal_io_timing" if group == "walIO" else "track_io_timing"
            if any(s["settings"][flag] != "on" for s in (before, after)):
                for k in keys:
                    if k.endswith("_time"):
                        diff[k] = None
    return changes
