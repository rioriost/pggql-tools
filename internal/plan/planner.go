package plan

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/source/factory"
	"github.com/rioriost/pggql-tools/internal/target/pggql"
)

// RunPlan inspects the source dataset, optionally runs target PostgreSQL preflight if a target DSN is available,
// and creates a canonical PlanDocument (writing it to outPath if non-empty).
func RunPlan(ctx context.Context, cfg *config.JobConfig, outPath string) (*config.PlanDocument, error) {
	if cfg == nil {
		return nil, fmt.Errorf("job config is required")
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	reader, err := factory.OpenReader(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open source reader: %w", err)
	}
	defer func() { _ = reader.Close() }()

	insp, err := reader.Inspect(ctx)
	if err != nil {
		return nil, fmt.Errorf("inspect source: %w", err)
	}
	if cfg.Mapping.Unsupported == "fail" && len(insp.UnsupportedTypes) > 0 {
		return nil, fmt.Errorf("ERR_UNSUPPORTED_PROPERTY_TYPE: source reported unsupported types: %v", insp.UnsupportedTypes)
	}

	var preflightMap map[string]any
	if dsn := strings.TrimSpace(os.Getenv(cfg.Target.DSNEnv)); dsn != "" {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return nil, fmt.Errorf("connect target postgres (%s): %w", cfg.Target.DSNEnv, err)
		}
		defer pool.Close()

		pf, err := pggql.PreflightCheck(ctx, pool, cfg.Target.Graph)
		if err != nil {
			return nil, err
		}
		preflightMap = pf.ToMap()
	}

	doc, err := config.NewPlanDocument(
		*cfg,
		insp.SnapshotFingerprint,
		insp.EstimatedNodes,
		insp.EstimatedEdges,
		insp.SupportsResume,
		preflightMap,
	)
	if err != nil {
		return nil, err
	}

	if strings.TrimSpace(outPath) != "" {
		if err := config.SavePlanDocument(outPath, doc); err != nil {
			return nil, fmt.Errorf("write plan document to %q: %w", outPath, err)
		}
	}
	return doc, nil
}
