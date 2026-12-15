package job

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/pipeline"
	"github.com/rioriost/pggql-tools/internal/source/factory"
	"github.com/rioriost/pggql-tools/internal/target/pggql"
	"github.com/rioriost/pggql-tools/internal/verify"
)

// OpenTargetPool connects to the target PostgreSQL database using Target.DSNEnv or TargetDSN fallback.
func OpenTargetPool(ctx context.Context, dsnEnv string, explicitDSN string) (*pgxpool.Pool, error) {
	dsn := strings.TrimSpace(explicitDSN)
	if dsn == "" && strings.TrimSpace(dsnEnv) != "" {
		dsn = strings.TrimSpace(os.Getenv(strings.TrimSpace(dsnEnv)))
	}
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("PGGQL_TARGET_DSN"))
	}
	if dsn == "" {
		return nil, fmt.Errorf("target PostgreSQL DSN is empty (set %q or PGGQL_TARGET_DSN)", dsnEnv)
	}
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse target postgres config: %w", err)
	}
	if poolCfg.MaxConns < 24 {
		poolCfg.MaxConns = 24
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("connect target postgres: %w", err)
	}
	return pool, nil
}

// ExecuteLoad runs a migration job from a PlanDocument or JobConfig.
func ExecuteLoad(ctx context.Context, cfg *config.JobConfig, planDoc *config.PlanDocument, jobID string, explicitDSN string) (*pipeline.RunStats, error) {
	if cfg == nil && planDoc != nil {
		c := planDoc.Config
		cfg = &c
	}
	if cfg == nil {
		return nil, fmt.Errorf("job config or plan document is required")
	}
	cfg.ApplyDefaults()

	pool, err := OpenTargetPool(ctx, cfg.Target.DSNEnv, explicitDSN)
	if err != nil {
		return nil, err
	}
	defer pool.Close()

	reader, err := factory.OpenReader(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open source reader: %w", err)
	}
	defer func() { _ = reader.Close() }()

	return pipeline.RunLoadWithJobID(ctx, pool, reader, cfg, planDoc, jobID)
}

// ExecuteStatus queries the migration job status from pgt_meta.migration_job.
func ExecuteStatus(ctx context.Context, cfg *config.JobConfig, jobID string, explicitDSN string) (*ledger.JobRecord, error) {
	dsnEnv := "PGGQL_TARGET_DSN"
	if cfg != nil && cfg.Target.DSNEnv != "" {
		dsnEnv = cfg.Target.DSNEnv
	}
	pool, err := OpenTargetPool(ctx, dsnEnv, explicitDSN)
	if err != nil {
		return nil, err
	}
	defer pool.Close()

	if strings.TrimSpace(jobID) != "" {
		return ledger.GetJob(ctx, pool, jobID)
	}
	if cfg != nil && cfg.Target.Graph != "" {
		return ledger.GetJobByTargetGraph(ctx, pool, cfg.Target.Graph)
	}
	return nil, fmt.Errorf("--job or --config with target.graph is required for status")
}

// ExecuteVerify runs Tier 1, Tier 2, and Tier 3 verification for a loaded graph.
func ExecuteVerify(ctx context.Context, cfg *config.JobConfig, planDoc *config.PlanDocument, jobID string, explicitDSN string) (*verify.Result, error) {
	if cfg == nil && planDoc != nil {
		c := planDoc.Config
		cfg = &c
	}
	if cfg == nil {
		return nil, fmt.Errorf("job config or plan document is required for verify")
	}
	cfg.ApplyDefaults()

	pool, err := OpenTargetPool(ctx, cfg.Target.DSNEnv, explicitDSN)
	if err != nil {
		return nil, err
	}
	defer pool.Close()

	reader, err := factory.OpenReader(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open source reader: %w", err)
	}
	defer func() { _ = reader.Close() }()

	if strings.TrimSpace(jobID) == "" && planDoc != nil {
		jobID = planDoc.PlanHash
	}
	return verify.Verify(ctx, pool, reader, cfg, jobID)
}

// ExecutePublish publishes a VERIFIED shadow graph to the target graph name and optionally grants read privileges.
func ExecutePublish(ctx context.Context, cfg *config.JobConfig, jobID string, appRole string, explicitDSN string) (*ledger.JobRecord, error) {
	dsnEnv := "PGGQL_TARGET_DSN"
	if cfg != nil && cfg.Target.DSNEnv != "" {
		dsnEnv = cfg.Target.DSNEnv
	}
	pool, err := OpenTargetPool(ctx, dsnEnv, explicitDSN)
	if err != nil {
		return nil, err
	}
	defer pool.Close()

	if strings.TrimSpace(jobID) == "" && cfg != nil && cfg.Target.Graph != "" {
		rec, err := ledger.GetJobByTargetGraph(ctx, pool, cfg.Target.Graph)
		if err != nil {
			return nil, err
		}
		jobID = rec.JobID
	}

	rec, err := pggql.PublishGraph(ctx, pool, jobID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(appRole) != "" {
		if err := pggql.GrantReadPrivileges(ctx, pool, rec.StorageSchema, appRole); err != nil {
			return nil, err
		}
	}
	return rec, nil
}
