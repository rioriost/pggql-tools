"""Black-box regression tests. Only run against disposable pggql containers."""
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

binary = str(Path(sys.argv[1]).resolve())
dsn = os.environ["PGGQL_TARGET_DSN"]
prefix = "reg_" + uuid.uuid4().hex[:10]
os.environ["PGGQL_WRITER_WORKERS"] = "2"
os.environ["SOURCE_DSN"] = dsn


def sql(statement):
    return subprocess.check_output(["psql", "-d", dsn,"-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement],
                                   text=True, timeout=20).strip()


def run(*args, code=0):
    proc = subprocess.run([binary, *args], text=True, capture_output=True, timeout=60)
    assert proc.returncode == code, (args, proc.returncode, proc.stderr, proc.stdout[:500])
    return json.loads(proc.stdout or "{}")


def assert_edge_map_analyzed(job, *, expect_nodes):
    phases = job["phaseNs"]
    assert phases["analyzeEdgeMap"] > 0
    assert sum(phases.values()) // 1_000_000 == job["durationMs"]
    assert ("nodes" in phases) == ("finalizeNodes" in phases) == expect_nodes
    # This small fixture has three edges per successful job, so every such
    # job must appear in the most-common values after a full-table sample.
    assert sql(f"""select exists (
        select 1 from pg_stats
        where schemaname='pgt_meta' and tablename='edge_map' and attname='job_id'
          and '{job["jobId"]}'::uuid = any(most_common_vals::text::uuid[])
    )""") == "t", "edge_map statistics do not cover the finalized job"


def plan(name, source, size=1):
    graph = prefix + "_" + name
    cfg = {"apiVersion": "pggql.tools/v1alpha1",
           "source": dict(source, dataset="regression", snapshot="frozen", consistency="frozen"),
           "target": {"dsnEnv": "PGGQL_TARGET_DSN", "graph": graph},
           "limits": {"batchRows": size}}
    Path("config.json").write_text(json.dumps(cfg))
    run("plan", "-c", "config.json", "--out", graph + ".json")
    return ["-p", graph + ".json"]


@contextmanager
def held_lock(statement):
    lock = subprocess.Popen(["psql", "-d", dsn, "-XAtq", "-v", "ON_ERROR_STOP=1"],
                            text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    try:
        lock.stdin.write(f"BEGIN; SET LOCAL lock_timeout = '15s'; {statement}; SELECT 'locked';\n")
        lock.stdin.flush()
        for line in lock.stdout:
            if line.strip() == "locked":
                break
        else:
            raise AssertionError("could not acquire test lock")
        yield
    finally:
        lock.stdin.close()
        lock.wait(timeout=10)


def interrupted(op, args, statement, blocked, other):
    with held_lock(statement):
        proc = subprocess.Popen([binary, op, *args], stdout=subprocess.DEVNULL)
        try:
            for _ in range(400):
                if int(sql("select count(*) from pg_stat_activity where wait_event_type='Lock' "
                           f"and query like '%{blocked}%'")):
                    break
                assert proc.poll() is None
                time.sleep(.01)
            else:
                raise AssertionError("never reached " + blocked)
            other()
        finally:
            if proc and proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


def test_contract():
    nodes, edges = Path("nodes.csv").absolute(), Path("edges.csv").absolute()
    csv = {"kind": "csv", "csv": {
        "nodes": [{"path": str(nodes), "keyColumn": "id", "keyType": "int64", "labels": ["Person"],
                   "properties": {"name": {"column": "name", "type": "string"}}}],
        "edges": [{"path": str(edges), "keyColumn": "id", "keyType": "int64",
                   "fromColumn": "src", "fromKeyType": "int64", "toColumn": "dst",
                   "toKeyType": "int64", "label": "KNOWS", "directed": True}]}}
    initial = "id,name\n1,Alice\n2,Bob\n"
    nodes.write_text(initial)
    edges.write_text("id,src,dst\n11,1,2\n11,2,1\n")
    duplicate = plan("dup", csv)
    run("load", *duplicate, code=2)
    run("verify", *duplicate, code=5)
    run("publish", *duplicate, code=2)

    valid = "id,src,dst\n11,1,2\n12,1,2\n13,1,1\n"
    edges.write_text(valid)
    p = plan("valid", csv)
    load = run("load", *p)
    assert_edge_map_analyzed(load, expect_nodes=True)
    shadow, target = load["storageSchema"], load["targetGraph"]
    assert shadow != target
    original = Path(p[1]).read_bytes()
    run("verify", *p, "--report", p[1], code=2)
    assert Path(p[1]).read_bytes() == original
    run("load", *p, "--job", prefix + "_foreign", code=2)
    assert sql(f"select count(*) from gql.graphs where graph_name='{target}'") == "0"
    first = run("verify", *p)
    assert first["phaseNs"]["targetEdges"] > 0
    assert sum(first["phaseNs"].values()) // 1_000_000 == first["durationMs"]
    assert first["passed"] and first["tier1"]["mappedEdges"] == 3
    # Build a different, valid plan, then restore the original source. Even
    # when the current contents agree, the explicit job must match the plan.
    nodes.write_text(initial.replace("Alice", "Other"))
    run("plan", "-c", "config.json", "--out", "different.json")
    nodes.write_text(initial)
    run("verify", "-p", "different.json", "--job", load["jobId"], code=5)
    run("publish", *p, code=2)
    run("verify", *p)
    edges.write_text(valid.replace("11,", "21,"))
    changed = run("verify", *p, "--report", "check.json", code=4)
    assert changed["tier2"]["sourceEdgeDigest"] != first["tier2"]["sourceEdgeDigest"]
    assert run("status", *p)["state"] == "FINALIZE_GRAPH"
    run("publish", *p, code=2)
    edges.write_text(valid)
    run("verify", *p, "--report", "check.json")
    interrupted("verify", p, f"lock {shadow}.nodes in access exclusive mode", shadow + "%nodes",
                lambda: run("publish", *p, code=3))
    assert run("status", *p)["state"] == "FINALIZE_GRAPH"
    run("publish", *p, code=2)
    run("verify", *p)
    nodes.rename("missing")
    run("verify", *p, "--report", "check.json", code=5)
    assert json.loads(Path("check.json").read_text())["status"] == "INCOMPLETE"
    run("publish", *p, code=2)
    Path("missing").rename(nodes)
    run("verify", *p)
    run("publish", *p, "--grant-read-role", prefix + "_absent", code=2)
    assert run("status", *p)["state"] == "VERIFIED"
    assert sql(f"select count(*) from {shadow}.nodes") == "2"
    sql(f"update {shadow}.nodes set properties=properties")
    run("publish", *p, code=2)
    run("verify", *p)
    assert run("publish", *p, "--grant-read-role", "postgres")["state"] == "PUBLISHED"
    run("load", *p, "--job", prefix + "_other", code=2)
    assert sql(f"select count(*) from {target}.nodes") == "2"
    run("verify", *p)
    assert run("status", *p)["state"] == "PUBLISHED"

    # Kill a real loader at the last edge / adjacency boundary, then exercise
    # the negative path before resuming. No production failpoint is needed.
    nodes.write_text(initial + "".join(f"{i},P{i}\n" for i in range(3, 603)))
    p = plan("crash", csv)
    graph = prefix + "_crash"
    # Stop the first node write until the private schema exists and the
    # adjacency barrier is installed. Polling STAGE_NODES alone can miss
    # the entire phase on a fast server or with slow client startup.
    child = None
    barrier = ExitStack()
    try:
        with held_lock("LOCK TABLE pgt_meta.id_map IN SHARE MODE"):
            child = subprocess.Popen([binary, "load", *p], stdout=subprocess.DEVNULL)
            deadline = time.monotonic() + 45
            while True:
                shadow = sql("select storage_schema from pgt_meta.migration_job "
                             f"where target_graph='{graph}'")
                if shadow:
                    break
                assert child.poll() is None and time.monotonic() < deadline, "job was not created"
                time.sleep(.05)
            barrier.enter_context(held_lock(f"LOCK TABLE {shadow}._graph IN SHARE MODE"))
        deadline = time.monotonic() + 60
        while sql(f"""select count(*) from pg_stat_activity where wait_event_type='Lock'
                      and query like '%{shadow}%generation = generation + 1%'""") != "1":
            assert child.poll() is None and time.monotonic() < deadline, "did not reach adjacency rebuild"
            time.sleep(.05)
        run("resume", *p, code=3)
    finally:
        if child is not None and child.poll() is None:
            child.kill()
            child.wait(timeout=10)
        barrier.close()
    assert run("status", *p)["state"] == "STAGE_EDGES"
    for state in ("VERIFIED", "PUBLISHED"):
        try:
            sql(f"update pgt_meta.migration_job set state='{state}' where target_graph='{graph}'")
        except subprocess.CalledProcessError:
            pass
        else:
            raise AssertionError("unguarded SQL state promotion")
    run("verify", *p, code=5)
    run("publish", *p, code=2)
    # Hold a test-only trigger inside one direction. Killing the loader here
    # exercises both the committed clear and the committed outbound pass.
    for incoming in ("false", "true"):
        key = uuid.uuid4().int % 2**62
        sql(f"""create or replace function {shadow}.pause_build() returns trigger
              language plpgsql as $$begin perform pg_advisory_xact_lock({key}); return NEW; end$$;
              create trigger pause_build before insert on {shadow}._adj_base
              for each row when (NEW.incoming = {incoming}) execute function {shadow}.pause_build();
              alter table {shadow}._adj_base enable always trigger pause_build""")
        def partial():
            assert sql(f"select count(*) from {shadow}._adj_base where incoming") == "0"
            assert (int(sql(f"select count(*) from {shadow}._adj_base where not incoming")) > 0) == (incoming == "true")
        interrupted("resume", p, f"select pg_advisory_xact_lock({key})", "_adj_base (node_id", partial)
        sql(f"drop trigger pause_build on {shadow}._adj_base")
        run("verify", *p, code=5)
        run("publish", *p, code=2)
    # An interruption while waiting to refresh the shared mapping statistics
    # must leave the job resumable, even after both adjacency passes finished.
    interrupted("resume", p, "lock pgt_meta.edge_map in share update exclusive mode",
                "ANALYZE pgt_meta.edge_map", lambda: run("publish", *p, code=3))
    assert run("status", *p)["state"] == "STAGE_EDGES"
    resumed = run("resume", *p)
    assert_edge_map_analyzed(resumed, expect_nodes=False)
    run("verify", *p)
    assert sql(f"select count(*) from {shadow}.nodes n cross join lateral "
               f"gql.walk('{shadow}',n.id,1) w where w.depth=1") == "3"
    sql(f"delete from {shadow}._adj_base where incoming")
    assert not run("verify", *p, code=4)["tier1"]["adjacencyChecked"]
    run("publish", *p, code=2)

    nodes.write_text(initial + "".join(f"{i},P{i}\n" for i in range(3, 10001)))
    p = plan("drift", csv, 500)
    run("load", *p)
    run("verify", *p)
    nodes.write_text(nodes.read_text().replace("Alice", "Other"))
    run("resume", *p, code=2)
    for path in ["warm", "cold"]:
        if path == "cold":
            os.environ["PGGQL_TEMP_DIR"] = str(Path("cold").absolute())
            Path("cold").mkdir()
        assert not run("verify", *p, code=4)["passed"]
    run("publish", *p, code=2)

    if os.environ.get("PGGQL_TEST_NEO4J"):
        for label in ("Person", "User"):
            for pagesize in (1, 2, 10):
                source = dict(kind="neo4j", dataset="keys", snapshot="fixed", consistency="frozen",
                              uriEnv="PGGQL_NEO_URI", authEnv="PGGQL_NEO_AUTH", database="neo4j",
                              nodeKey="n.k", edgeKey="r.k",
                              neo4j=dict(fetchRows=pagesize, nodeLabels=[label], seekMode="label-index"))
                cfg = dict(apiVersion="pggql.tools/v1alpha1", source=source,
                           target=dict(dsnEnv="PGGQL_TARGET_DSN", graph=prefix + "_neo"))
                Path("keys.json").write_text(json.dumps(cfg))
                check = subprocess.run([binary, "plan", "-c", "keys.json", "--out", "keys-plan.json"],
                                       text=True, capture_output=True, timeout=30)
                assert check.returncode == 2 and "non-null, unique" in check.stderr, check.stderr

    postgres = {"kind": "postgres", "dsnEnv": "SOURCE_DSN", "postgres": {"readMode": "keyset",
        "nodes": [{"query": "SELECT id, (CASE id WHEN 1 THEN 0 WHEN 2 THEN -12.3 WHEN 3 THEN NULL "
                            "WHEN 4 THEN 1234567890123456789012.34 ELSE 12.3 END)::numeric(30,4) AS amount "
                            "FROM generate_series(1,150) id",
                   "keyColumn": "id", "labels": ["Person"], "properties": {"amount": "decimal"}}]}}
    for workers in [24, 32]:
        os.environ["PGGQL_WRITER_WORKERS"] = str(workers)
        os.environ["PGGQL_TARGET_DSN"] = dsn + ("&" if "?" in dsn else "?") + "pool_max_conns=24"
        p = plan("numeric" + str(workers), postgres)
        job = run("load", *p)
        assert job["nodeRows"] == 150
        assert sql("select count(*) from " + job["storageSchema"] + ".nodes where "
                   "scale((gql.unpack_numeric_scalar(gql.get_property_scalar(properties,'amount'))).exact)=4") == "149"
        assert sql("select count(*) from " + job["storageSchema"] + ".nodes where "
                   "(gql.unpack_numeric_scalar(gql.get_property_scalar(properties,'amount'))).exact::text "
                   "in ('0.0000','-12.3000','1234567890123456789012.3400')") == "3"
        run("verify", *p)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        os.chdir(work)
        os.environ["PGGQL_TEMP_DIR"] = work
        test_contract()
        print("Migration contract checks passed")
