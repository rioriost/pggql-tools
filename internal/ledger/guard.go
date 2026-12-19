package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrBusy = errors.New("graph is already in use")

// LockGraph pins one connection for the entire operation, including commits
// on worker connections. Never return a possibly locked session to the pool.
func LockGraph(ctx context.Context, pool *pgxpool.Pool, graph string) (*pgxpool.Conn, func(), error) {
	c, err := pool.Acquire(ctx)
	if err != nil {
		return nil, nil, err
	}
	key := "pggql_tools:" + graph
	var ok bool
	err = c.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1,0))", key).Scan(&ok)
	if err != nil {
		_ = c.Hijack().Close(context.Background())
		return nil, nil, err
	}
	if !ok {
		c.Release()
		return nil, nil, fmt.Errorf("%w: %s", ErrBusy, graph)
	}
	return c, func() {
		release, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var unlocked bool
		if err := c.QueryRow(release, "SELECT pg_advisory_unlock(hashtextextended($1,0))", key).Scan(&unlocked); err != nil || !unlocked {
			_ = c.Hijack().Close(release)
			return
		}
		c.Release()
	}, nil
}

type Queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Ownership is independent of a graph name. Legacy jobs without proof of
// ownership must never be adopted just because a schema has the right name.
func CheckOwner(ctx context.Context, q Queryer, j *JobRecord) (int64, error) {
	var epoch int64
	err := q.QueryRow(ctx, `SELECT o.epoch FROM pgt_meta.graph_owner o
 JOIN pg_namespace n ON n.oid=o.schema_oid
 JOIN gql.graphs g ON g.storage_schema=n.nspname
 WHERE o.job_id=$1 AND o.target_graph=$2 AND n.nspname=$3 AND g.graph_name=$4`, j.JobID, j.TargetGraph, j.StorageSchema, j.ShadowGraph).Scan(&epoch)
	if err != nil {
		return 0, fmt.Errorf("graph ownership or schema identity mismatch for job %s: %w", j.JobID, err)
	}
	return epoch, nil
}

// Each worker pins the lease row through commit. A new coordinator cannot
// increment the epoch while a previous worker still has writes in flight.
type epochKey struct{}

func WithEpoch(ctx context.Context, epoch int64) context.Context {
	return context.WithValue(ctx, epochKey{}, epoch)
}
func Epoch(ctx context.Context) int64 { v, _ := ctx.Value(epochKey{}).(int64); return v }
func Fence(ctx context.Context, tx pgx.Tx, jobID, schema, state string) error {
	var valid bool
	err := tx.QueryRow(ctx, `SELECT true FROM pgt_meta.graph_owner o
 JOIN pgt_meta.migration_job j USING(job_id) JOIN pg_namespace n ON n.oid=o.schema_oid
 WHERE o.job_id=$1 AND o.epoch=$2 AND n.nspname=$3 AND j.state=$4 FOR SHARE OF o`, jobID, Epoch(ctx), schema, state).Scan(&valid)
	if err != nil {
		return fmt.Errorf("stale writer for job %s: %w", jobID, err)
	}
	return nil
}

// PinGraph excludes concurrent mutations across the parallel read transactions.
func PinGraph(ctx context.Context, tx pgx.Tx, j *JobRecord) error {
	s := pgx.Identifier{j.StorageSchema}.Sanitize()
	_, err := tx.Exec(ctx, fmt.Sprintf("LOCK TABLE %[1]s._graph,%[1]s.nodes,%[1]s.edges,%[1]s._adj_base,%[1]s._adj_delta, pgt_meta.id_map, pgt_meta.edge_map, pgt_meta.batch_log IN SHARE MODE", s))
	if err != nil {
		return err
	}
	_, err = CheckOwner(ctx, tx, j)
	return err
}

func EnsureMetadata(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := ensureMetadataInTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// mapping_truncated was introduced with the INSERT/TRUNCATE guards. It is
// committed atomically with all triggers and the one-time invalidation.
func ensureMetadataInTx(ctx context.Context, tx pgx.Tx) error {
	const installed = `SELECT to_regprocedure('pgt_meta.mapping_truncated()') IS NOT NULL`
	var ready bool
	if err := tx.QueryRow(ctx, installed).Scan(&ready); err != nil || ready {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('pggql_tools:bootstrap',0))`); err != nil {
		return err
	}
	// A concurrent loader may already have upgraded the same database.
	if err := tx.QueryRow(ctx, installed).Scan(&ready); err != nil || ready {
		return err
	}
	return EnsureSchema(ctx, tx)
}
