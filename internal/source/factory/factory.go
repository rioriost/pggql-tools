package factory

import (
	"context"
	"fmt"
	"strings"

	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/source"
	"github.com/rioriost/pggql-tools/internal/source/age"
	"github.com/rioriost/pggql-tools/internal/source/cosmos"
	"github.com/rioriost/pggql-tools/internal/source/csv"
	"github.com/rioriost/pggql-tools/internal/source/neo4j"
	"github.com/rioriost/pggql-tools/internal/source/postgres"
)

// OpenReader constructs a source.Reader for the configured Source.Kind.
func OpenReader(ctx context.Context, cfg *config.JobConfig) (source.Reader, error) {
	if cfg == nil {
		return nil, fmt.Errorf("job config is required")
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	dedup := cfg.Mapping.Labels == "" || cfg.Mapping.Labels == "deduplicate"

	switch strings.ToLower(strings.TrimSpace(cfg.Source.Kind)) {
	case "csv":
		return csv.NewReaderFromSource(cfg.Source, cfg.Mapping)
	case "postgres":
		if cfg.Source.Postgres == nil {
			return nil, fmt.Errorf("source.postgres configuration is required")
		}
		return postgres.NewReader(
			ctx,
			*cfg.Source.Postgres,
			postgres.WithSourceConfig(cfg.Source),
			postgres.WithDeduplicateLabels(dedup),
		)
	case "age":
		if cfg.Source.AGE == nil {
			return nil, fmt.Errorf("source.age configuration is required")
		}
		return age.NewReader(
			ctx,
			*cfg.Source.AGE,
			age.WithSourceConfig(cfg.Source),
			age.WithDeduplicateLabels(dedup),
		)
	case "neo4j":
		var ncfg config.Neo4jConfig
		if cfg.Source.Neo4j != nil {
			ncfg = *cfg.Source.Neo4j
		}
		return neo4j.NewReader(
			ctx,
			ncfg,
			neo4j.WithSourceConfig(cfg.Source),
			neo4j.WithDeduplicateLabels(dedup),
		)
	case "cosmos":
		if cfg.Source.Cosmos == nil {
			return nil, fmt.Errorf("source.cosmos configuration is required")
		}
		return cosmos.NewReader(
			ctx,
			*cfg.Source.Cosmos,
			cosmos.WithSourceConfig(cfg.Source),
			cosmos.WithDeduplicateLabels(dedup),
		)
	default:
		return nil, fmt.Errorf("unsupported source.kind %q", cfg.Source.Kind)
	}
}
