package ledger

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// No extension required. The schema and fixtures exist only in the enclosing
// transaction, on a disposable database with no preexisting ledger.
func TestLedgerInvalidatesVerification(t *testing.T) {
	dsn := os.Getenv("PGGQL_TEST_LEDGER_DSN")
	if dsn == "" {
		t.Skip("set PGGQL_TEST_LEDGER_DSN to a disposable PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	exec := func(sql string) {
		t.Helper()
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE SCHEMA pgt_meta")
	if err := ensureMetadataInTx(ctx, tx); err != nil {
		t.Fatal(err)
	}
	exec(`
CREATE SCHEMA trial;
CREATE TABLE trial._graph(generation bigint);
INSERT INTO trial._graph VALUES(1);
INSERT INTO pgt_meta.migration_job(job_id,plan_sha256,source_uri,target_graph,shadow_graph,storage_schema,state)
 VALUES ('00000000-0000-0000-0000-000000000001','a','csv','trial','shadow','trial','FINALIZE_GRAPH');
INSERT INTO pgt_meta.graph_owner(target_graph,job_id,schema_oid)
 SELECT target_graph,job_id,'trial'::regnamespace FROM pgt_meta.migration_job;
INSERT INTO pgt_meta.id_map SELECT job_id,1,'original',1 FROM pgt_meta.migration_job;
INSERT INTO pgt_meta.edge_map SELECT job_id,'original',1 FROM pgt_meta.migration_job;
INSERT INTO pgt_meta.batch_log(job_id,phase,batch_seq,cursor_lo,cursor_hi,row_count,payload_sha256)
 SELECT job_id,'NODES',1,'{}','{}',1,'a' FROM pgt_meta.migration_job;
INSERT INTO pgt_meta.checks(job_id,epoch,plan_sha256,generation,status)
 SELECT j.job_id,o.epoch,j.plan_sha256,1,'PASS'
 FROM pgt_meta.migration_job j JOIN pgt_meta.graph_owner o USING(job_id);
UPDATE pgt_meta.migration_job SET state='VERIFIED';`)
	t.Run("fenced_bulk_inserts_preserve_epoch", func(t *testing.T) {
		sub, err := tx.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Rollback(ctx)
		if _, err := sub.Exec(ctx, `
UPDATE pgt_meta.migration_job SET state='STAGE_NODES';
SET LOCAL session_replication_role = replica;
INSERT INTO pgt_meta.id_map SELECT job_id,1,int4send(i),i FROM pgt_meta.migration_job,generate_series(2,10001) i;
INSERT INTO pgt_meta.edge_map SELECT job_id,int4send(i),i FROM pgt_meta.migration_job,generate_series(2,10001) i;
INSERT INTO pgt_meta.batch_log(job_id,phase,batch_seq,cursor_lo,cursor_hi,row_count,payload_sha256)
 SELECT job_id,'NODES',i,'{}','{}',1,'a' FROM pgt_meta.migration_job,generate_series(2,10001) i;
SET LOCAL session_replication_role = origin;`); err != nil {
			t.Fatal(err)
		}
		var unchanged bool
		if err := sub.QueryRow(ctx, `SELECT o.epoch=v.epoch
 FROM pgt_meta.graph_owner o JOIN pgt_meta.checks v USING(job_id)`).Scan(&unchanged); err != nil {
			t.Fatal(err)
		}
		if !unchanged {
			t.Error("batch writes invalidated their own lease")
		}
	})
	t.Run("upgrade_requires_reverification_once", func(t *testing.T) {
		sub, err := tx.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Rollback(ctx)
		if _, err = sub.Exec(ctx, "DROP FUNCTION pgt_meta.mapping_truncated() CASCADE"); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err = ensureMetadataInTx(ctx, sub); err != nil {
				t.Fatal(err)
			}
			var invalidated bool
			if err = sub.QueryRow(ctx, `SELECT j.state='FINALIZE_GRAPH' AND o.epoch=v.epoch+1
 FROM pgt_meta.migration_job j JOIN pgt_meta.graph_owner o USING(job_id)
 JOIN pgt_meta.checks v USING(job_id)`).Scan(&invalidated); err != nil {
				t.Fatal(err)
			}
			if !invalidated {
				t.Error("upgrade did not invalidate the old verification exactly once")
			}
		}
		if _, err = sub.Exec(ctx, "UPDATE pgt_meta.migration_job SET state='VERIFIED'"); err == nil {
			t.Error("pre-upgrade PASS can still promote a job")
		}
	})
	for name, mutation := range map[string]string{
		"insert_id":   "INSERT INTO pgt_meta.id_map SELECT job_id,1,'extra',2 FROM pgt_meta.migration_job",
		"insert_edge": "INSERT INTO pgt_meta.edge_map SELECT job_id,'extra',2 FROM pgt_meta.migration_job",
		"insert_batch": `INSERT INTO pgt_meta.batch_log(job_id,phase,batch_seq,cursor_lo,cursor_hi,row_count,payload_sha256)
 SELECT job_id,'EDGES',1,'{}','{}',1,'b' FROM pgt_meta.migration_job`,
		"truncate_id":    "TRUNCATE pgt_meta.id_map",
		"truncate_edge":  "TRUNCATE pgt_meta.edge_map",
		"truncate_batch": "TRUNCATE pgt_meta.batch_log",
		"update_id":      "UPDATE pgt_meta.id_map SET dst_node_id=2",
		"delete_edge":    "DELETE FROM pgt_meta.edge_map",
	} {
		t.Run(name, func(t *testing.T) {
			sub, err := tx.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Rollback(ctx)
			if _, err = sub.Exec(ctx, mutation); err != nil {
				t.Fatal(err)
			}
			var invalidated bool
			if err = sub.QueryRow(ctx, `SELECT j.state='FINALIZE_GRAPH' AND o.epoch>v.epoch
 FROM pgt_meta.migration_job j JOIN pgt_meta.graph_owner o USING(job_id)
 JOIN pgt_meta.checks v USING(job_id)`).Scan(&invalidated); err != nil {
				t.Fatal(err)
			}
			if !invalidated {
				t.Error("stale verification survived")
			}
			if _, err = sub.Exec(ctx, "UPDATE pgt_meta.migration_job SET state='PUBLISHED'"); err == nil {
				t.Error("stale promotion succeeded")
			}
		})
	}
}
