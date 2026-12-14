// SPDX-License-Identifier: MIT

package configs

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/prodsim/fixture"
	"github.com/rioriost/pggql-tools/internal/prodsim/seed"
	"go.yaml.in/yaml/v3"
)

// Options configures GenerateJobConfig for any of the 7 production-simulation sources.
type Options struct {
	SourceKind       string // "csv", "postgres", "age", "neo4j", "neo4j44", "neo4j526", "cosmos", "gremlin"
	JobID            string
	Dataset          string
	Snapshot         string
	FixtureDir       string
	SourceDSNEnv     string
	SourceURIEnv     string
	SourceAuthEnv    string
	SourceDatabase   string
	SourceSchema     string
	SourceGraph      string
	CosmosContainer  string
	TargetDSNEnv     string
	TargetGraph      string
	StorageSchema    string
	VerifyMode       string
	BatchRows        int
	CheckpointPages  int
	LockTimeout      string
	StatementTimeout string
	Neo4jFetchRows   int
	CosmosPageSize   int
}

// GenerateJobConfig builds and validates a config.JobConfig for csv, postgres, age,
// neo4j (neo4j44/neo4j526), cosmos (nosql), or gremlin.
func GenerateJobConfig(opts Options) (*config.JobConfig, error) {
	kindRaw := strings.ToLower(strings.TrimSpace(opts.SourceKind))
	if kindRaw == "" {
		return nil, errors.New("source kind is required")
	}

	plan, err := fixture.BuildPlan(fixture.PhaseTiny)
	if err != nil {
		return nil, err
	}

	dataset := strings.TrimSpace(opts.Dataset)
	if dataset == "" {
		dataset = fmt.Sprintf("prodsim-%s", kindRaw)
	}
	snapshot := strings.TrimSpace(opts.Snapshot)
	if snapshot == "" {
		snapshot = "seed-20260829"
	}
	targetDSNEnv := strings.TrimSpace(opts.TargetDSNEnv)
	if targetDSNEnv == "" {
		targetDSNEnv = "PGGQL_TARGET_DSN"
	}
	targetGraph := strings.TrimSpace(opts.TargetGraph)
	if targetGraph == "" {
		targetGraph = fmt.Sprintf("sim_%s_graph", strings.ReplaceAll(kindRaw, "-", "_"))
	}
	batchRows := opts.BatchRows
	if batchRows <= 0 {
		batchRows = 10000
	}

	cfg := &config.JobConfig{
		APIVersion: config.CurrentAPIVersion,
		Source: config.SourceConfig{
			Dataset:     dataset,
			Snapshot:    snapshot,
			Consistency: "frozen",
		},
		Target: config.TargetConfig{
			DSNEnv:  targetDSNEnv,
			Graph:   targetGraph,
			Mode:    "create",
			Storage: "native-typed-v3",
		},
		Mapping: config.MappingConfig{
			Unsupported: "fail",
			Labels:      "deduplicate",
		},
		Limits: config.LimitsConfig{
			BatchRows:   batchRows,
			BatchBytes:  8 * 1024 * 1024,
			MemoryBytes: 256 * 1024 * 1024,
		},
	}

	switch kindRaw {
	case "csv":
		fixtureDir := strings.TrimSpace(opts.FixtureDir)
		if fixtureDir == "" {
			fixtureDir = "."
		}
		cfg.Source.Kind = "csv"
		cfg.Source.CSV = buildCSVSourceConfig(fixtureDir, plan)

	case "postgres", "pg":
		dsnEnv := strings.TrimSpace(opts.SourceDSNEnv)
		if dsnEnv == "" {
			dsnEnv = firstSetEnvName("PGGQL_SOURCE_POSTGRES_DSN", "PGGQL_SOURCE_POSTGRES_DSN", "PGGQL_SRC_DSN")
		}
		schemaName := strings.TrimSpace(opts.SourceSchema)
		if schemaName == "" {
			schemaName = seed.DefaultPostgresSchema
		}
		cfg.Source.Kind = "postgres"
		cfg.Source.DSNEnv = dsnEnv
		cfg.Source.Postgres = buildPostgresSourceConfig(schemaName, plan, batchRows)

	case "age":
		dsnEnv := strings.TrimSpace(opts.SourceDSNEnv)
		if dsnEnv == "" {
			dsnEnv = firstSetEnvName("PGGQL_SOURCE_AGE_DSN", "PGGQL_SOURCE_AGE_DSN", "PGGQL_SRC_DSN")
		}
		graphName := strings.TrimSpace(opts.SourceGraph)
		if graphName == "" {
			graphName = seed.DefaultAGEGraphName
		}
		cfg.Source.Kind = "age"
		cfg.Source.DSNEnv = dsnEnv
		cfg.Source.AGE = &config.AGEConfig{
			GraphName: graphName,
			FetchRows: batchRows,
		}

	case "neo4j", "neo4j44", "neo4j526":
		uriEnv := strings.TrimSpace(opts.SourceURIEnv)
		if uriEnv == "" {
			uriEnv = firstSetEnvName("PGGQL_SOURCE_NEO4J_URI", "PGGQL_SOURCE_NEO4J_URI", "PGGQL_SRC_URI")
		}
		authEnv := strings.TrimSpace(opts.SourceAuthEnv)
		if authEnv == "" {
			authEnv = firstSetEnvName("PGGQL_SOURCE_NEO4J_AUTH", "PGGQL_SOURCE_NEO4J_AUTH", "PGGQL_SRC_AUTH")
		}
		dbName := strings.TrimSpace(opts.SourceDatabase)
		if dbName == "" {
			dbName = "neo4j"
		}
		fetchRows := opts.Neo4jFetchRows
		if fetchRows <= 0 {
			fetchRows = 10000
		}
		nodeLabels := make([]string, 0, len(plan.VertexSpecs))
		for _, spec := range plan.VertexSpecs {
			nodeLabels = append(nodeLabels, spec.Label)
		}
		edgeTypes := make([]string, 0, len(plan.EdgeSpecs))
		for _, spec := range plan.EdgeSpecs {
			edgeTypes = append(edgeTypes, spec.Type)
		}
		directed := true
		cfg.Source.Kind = "neo4j"
		cfg.Source.URIEnv = uriEnv
		cfg.Source.AuthEnv = authEnv
		cfg.Source.Database = dbName
		cfg.Source.NodeKey = "n.source_key"
		cfg.Source.EdgeKey = "r.source_key"
		cfg.Source.Neo4j = &config.Neo4jConfig{
			FetchRows:       fetchRows,
			NodeLabels:      nodeLabels,
			EdgeTypes:       edgeTypes,
			SeekMode:        "label-index",
			DirectedDefault: &directed,
		}

	case "cosmos", "nosql":
		uriEnv := strings.TrimSpace(opts.SourceURIEnv)
		if uriEnv == "" {
			uriEnv = firstSetEnvName("PGGQL_SOURCE_COSMOS_ENDPOINT", "PGGQL_SOURCE_COSMOS_ENDPOINT", "PGGQL_COSMOS_ENDPOINT", "PGGQL_SRC_URI")
		}
		authEnv := strings.TrimSpace(opts.SourceAuthEnv)
		if authEnv == "" {
			authEnv = firstSetEnvName("PGGQL_SOURCE_COSMOS_KEY", "PGGQL_SOURCE_COSMOS_KEY", "PGGQL_COSMOS_KEY", "PGGQL_SRC_AUTH")
		}
		dbName := strings.TrimSpace(opts.SourceDatabase)
		if dbName == "" {
			dbName = "sim_cosmos_db"
		}
		container := strings.TrimSpace(opts.CosmosContainer)
		if container == "" {
			container = "nosql_graph"
		}
		pageSize := opts.CosmosPageSize
		if pageSize <= 0 {
			pageSize = 1000
		}
		cfg.Source.Kind = "cosmos"
		cfg.Source.URIEnv = uriEnv
		cfg.Source.AuthEnv = authEnv
		cfg.Source.Database = dbName
		cfg.Source.Cosmos = buildCosmosNoSQLConfig(dbName, container, plan, pageSize)
		cfg.Source.Cosmos.EndpointEnv = uriEnv

	case "gremlin":
		uriEnv := strings.TrimSpace(opts.SourceURIEnv)
		if uriEnv == "" {
			uriEnv = firstSetEnvName("PGGQL_SOURCE_COSMOS_ENDPOINT", "PGGQL_SOURCE_COSMOS_ENDPOINT", "PGGQL_COSMOS_ENDPOINT", "PGGQL_SRC_URI")
		}
		authEnv := strings.TrimSpace(opts.SourceAuthEnv)
		if authEnv == "" {
			authEnv = firstSetEnvName("PGGQL_SOURCE_COSMOS_KEY", "PGGQL_SOURCE_COSMOS_KEY", "PGGQL_COSMOS_KEY", "PGGQL_SRC_AUTH")
		}
		dbName := strings.TrimSpace(opts.SourceDatabase)
		if dbName == "" {
			dbName = "sim_cosmos_db"
		}
		container := strings.TrimSpace(opts.CosmosContainer)
		if container == "" {
			container = "gremlin_graph"
		}
		pageSize := opts.CosmosPageSize
		if pageSize <= 0 {
			pageSize = 1000
		}
		cfg.Source.Kind = "cosmos"
		cfg.Source.URIEnv = uriEnv
		cfg.Source.AuthEnv = authEnv
		cfg.Source.Database = dbName
		cfg.Source.Cosmos = &config.CosmosConfig{
			EndpointEnv: uriEnv,
			Database:    dbName,
			Mode:        "gremlin",
			PageSize:    pageSize,
			Gremlin: &config.CosmosGremlinSpec{
				Container:            container,
				PartitionKeyProperty: "partitionKey",
				PropertyTypes: map[string]string{
					"source_key":   "int64",
					"tier_rank":    "int64",
					"global_seq":   "int64",
					"quantity":     "int64",
					"batch_epoch":  "int64",
					"score":        "float64",
					"distance_km":  "float64",
					"active":       "bool",
					"expedited":    "bool",
					"unit_cost":    "decimal",
					"freight_cost": "decimal",
				},
			},
		}

	default:
		return nil, fmt.Errorf("unsupported source kind %q", opts.SourceKind)
	}

	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate generated config: %w", err)
	}
	return cfg, nil
}

// WriteJobConfig writes a generated config.JobConfig to disk as YAML (or JSON when path ends with .json).
func firstSetEnvName(defaultName string, candidates ...string) string {
	for _, c := range candidates {
		if c != "" && strings.TrimSpace(os.Getenv(c)) != "" {
			return c
		}
	}
	return defaultName
}

func WriteJobConfig(path string, cfg *config.JobConfig) error {
	if cfg == nil {
		return errors.New("nil JobConfig")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	var (
		raw []byte
		err error
	)
	if strings.HasSuffix(strings.ToLower(path), ".json") {
		raw, err = json.MarshalIndent(cfg, "", "  ")
		if err == nil {
			raw = append(raw, '\n')
		}
	} else {
		raw, err = yaml.Marshal(cfg)
	}
	if err != nil {
		return fmt.Errorf("marshal job config: %w", err)
	}
	return os.WriteFile(path, raw, 0o644)
}

func buildCSVSourceConfig(fixtureDir string, plan fixture.Plan) *config.CSVConfig {
	vertexProps := map[string]config.CSVColumnSpec{
		"source_key":  {Column: "source_key", Type: "int64"},
		"external_id": {Column: "external_id", Type: "string"},
		"name":        {Column: "name", Type: "string"},
		"region":      {Column: "region", Type: "string"},
		"created_at":  {Column: "created_at", Type: "string"},
		"status":      {Column: "status", Type: "string"},
		"score":       {Column: "score", Type: "float64"},
		"active":      {Column: "active", Type: "bool"},
		"tier_rank":   {Column: "tier_rank", Type: "int64"},
		"global_seq":  {Column: "global_seq", Type: "int64"},
		"unit_cost":   {Column: "unit_cost", Type: "decimal"},
		"description": {Column: "description", Type: "string"},
	}

	edgeProps := map[string]config.CSVColumnSpec{
		"source_key":      {Column: "source_key", Type: "int64"},
		"relationship_id": {Column: "relationship_id", Type: "string"},
		"occurred_at":     {Column: "occurred_at", Type: "string"},
		"quantity":        {Column: "quantity", Type: "int64"},
		"batch_epoch":     {Column: "batch_epoch", Type: "int64"},
		"status":          {Column: "status", Type: "string"},
		"distance_km":     {Column: "distance_km", Type: "float64"},
		"expedited":       {Column: "expedited", Type: "bool"},
		"freight_cost":    {Column: "freight_cost", Type: "decimal"},
		"notes":           {Column: "notes", Type: "string"},
	}

	directed := true
	var nodes []config.CSVNodeMapping
	var edges []config.CSVEdgeMapping

	if manifest, err := fixture.ReadManifest(fixtureDir); err == nil {
		rootDir := fixtureDir
		if info, statErr := os.Stat(fixtureDir); statErr == nil && !info.IsDir() {
			rootDir = filepath.Dir(fixtureDir)
		}
		for _, f := range manifest.Files {
			if f.Rows == 0 {
				continue
			}
			fullPath := filepath.ToSlash(filepath.Join(rootDir, filepath.FromSlash(f.Path)))
			switch f.Kind {
			case "node":
				nodes = append(nodes, config.CSVNodeMapping{
					Path:       fullPath,
					KeyColumn:  "source_key",
					KeyType:    "int64",
					Labels:     []string{f.Name},
					Properties: vertexProps,
				})
			case "edge":
				edges = append(edges, config.CSVEdgeMapping{
					Path:        fullPath,
					KeyColumn:   "source_key",
					KeyType:     "int64",
					FromColumn:  "start_key",
					FromKeyType: "int64",
					ToColumn:    "end_key",
					ToKeyType:   "int64",
					Label:       f.Name,
					Directed:    &directed,
					Properties:  edgeProps,
				})
			}
		}
	}

	if len(nodes) == 0 && len(edges) == 0 {
		for _, spec := range plan.VertexSpecs {
			matches, _ := filepath.Glob(filepath.Join(fixtureDir, "nodes", spec.Label, "part-*.csv"))
			if len(matches) == 0 {
				matches = []string{filepath.Join(fixtureDir, "nodes", spec.Label, "part-00000.csv")}
			}
			for _, m := range matches {
				nodes = append(nodes, config.CSVNodeMapping{
					Path:       filepath.ToSlash(m),
					KeyColumn:  "source_key",
					KeyType:    "int64",
					Labels:     []string{spec.Label},
					Properties: vertexProps,
				})
			}
		}
		for _, spec := range plan.EdgeSpecs {
			matches, _ := filepath.Glob(filepath.Join(fixtureDir, "edges", spec.Type, "part-*.csv"))
			if len(matches) == 0 {
				matches = []string{filepath.Join(fixtureDir, "edges", spec.Type, "part-00000.csv")}
			}
			for _, m := range matches {
				edges = append(edges, config.CSVEdgeMapping{
					Path:        filepath.ToSlash(m),
					KeyColumn:   "source_key",
					KeyType:     "int64",
					FromColumn:  "start_key",
					FromKeyType: "int64",
					ToColumn:    "end_key",
					ToKeyType:   "int64",
					Label:       spec.Type,
					Directed:    &directed,
					Properties:  edgeProps,
				})
			}
		}
	}

	return &config.CSVConfig{
		Delimiter: ",",
		HasNull:   true,
		NullValue: "",
		Nodes:     nodes,
		Edges:     edges,
	}
}

func buildPostgresSourceConfig(schemaName string, plan fixture.Plan, fetchRows int) *config.PostgresConfig {
	vertexProps := map[string]string{
		"source_key": "int64",
		"score":      "float64",
		"active":     "bool",
		"tier_rank":  "int64",
		"global_seq": "int64",
		"unit_cost":  "decimal",
	}
	nodes := make([]config.PostgresNodeMapping, 0, len(plan.VertexSpecs))
	for _, spec := range plan.VertexSpecs {
		nodes = append(nodes, config.PostgresNodeMapping{
			Query: fmt.Sprintf(
				`SELECT id, source_key, external_id, name, region, created_at, status, score, active, tier_rank, global_seq, unit_cost, description FROM "%s"."%s"`,
				schemaName, spec.Label,
			),
			KeyColumn:  "id",
			Labels:     []string{spec.Label},
			Properties: vertexProps,
		})
	}

	edgeProps := map[string]string{
		"source_key":   "int64",
		"quantity":     "int64",
		"batch_epoch":  "int64",
		"distance_km":  "float64",
		"expedited":    "bool",
		"freight_cost": "decimal",
	}
	directed := true
	edges := make([]config.PostgresEdgeMapping, 0, len(plan.EdgeSpecs))
	for _, spec := range plan.EdgeSpecs {
		edges = append(edges, config.PostgresEdgeMapping{
			Query: fmt.Sprintf(
				`SELECT id, source_key, relationship_id, start_key, end_key, occurred_at, quantity, batch_epoch, status, distance_km, expedited, freight_cost, notes FROM "%s"."%s"`,
				schemaName, spec.Type,
			),
			KeyColumn:  "id",
			FromColumn: "start_key",
			ToColumn:   "end_key",
			Label:      spec.Type,
			Directed:   &directed,
			Properties: edgeProps,
		})
	}

	return &config.PostgresConfig{
		ReadMode:  "keyset",
		FetchRows: fetchRows,
		Nodes:     nodes,
		Edges:     edges,
	}
}

func buildCosmosNoSQLConfig(dbName, container string, plan fixture.Plan, pageSize int) *config.CosmosConfig {
	vertexProps := map[string]config.CosmosPropertySpec{
		"source_key":  {Pointer: "/source_key", Type: "int64"},
		"external_id": {Pointer: "/external_id", Type: "string"},
		"name":        {Pointer: "/name", Type: "string"},
		"region":      {Pointer: "/region", Type: "string"},
		"created_at":  {Pointer: "/created_at", Type: "string"},
		"status":      {Pointer: "/status", Type: "string"},
		"score":       {Pointer: "/score", Type: "float64"},
		"active":      {Pointer: "/active", Type: "bool"},
		"tier_rank":   {Pointer: "/tier_rank", Type: "int64"},
		"global_seq":  {Pointer: "/global_seq", Type: "int64"},
		"unit_cost":   {Pointer: "/unit_cost", Type: "decimal"},
		"description": {Pointer: "/description", Type: "string"},
	}

	nodes := make([]config.CosmosNodeMapping, 0, len(plan.VertexSpecs))
	for _, spec := range plan.VertexSpecs {
		nodes = append(nodes, config.CosmosNodeMapping{
			Container:  container,
			Query:      fmt.Sprintf("SELECT * FROM c WHERE c.kind = 'node' AND c.label = '%s'", spec.Label),
			KeyPointer: "/id",
			KeyType:    "string",
			Labels:     []string{spec.Label},
			Properties: vertexProps,
		})
	}

	edgeProps := map[string]config.CosmosPropertySpec{
		"source_key":      {Pointer: "/source_key", Type: "int64"},
		"relationship_id": {Pointer: "/relationship_id", Type: "string"},
		"occurred_at":     {Pointer: "/occurred_at", Type: "string"},
		"quantity":        {Pointer: "/quantity", Type: "int64"},
		"batch_epoch":     {Pointer: "/batch_epoch", Type: "int64"},
		"status":          {Pointer: "/status", Type: "string"},
		"distance_km":     {Pointer: "/distance_km", Type: "float64"},
		"expedited":       {Pointer: "/expedited", Type: "bool"},
		"freight_cost":    {Pointer: "/freight_cost", Type: "decimal"},
		"notes":           {Pointer: "/notes", Type: "string"},
	}

	directed := true
	edges := make([]config.CosmosEdgeMapping, 0, len(plan.EdgeSpecs))
	for _, spec := range plan.EdgeSpecs {
		edges = append(edges, config.CosmosEdgeMapping{
			Container:   container,
			Query:       fmt.Sprintf("SELECT * FROM c WHERE c.kind = 'edge' AND c.label = '%s'", spec.Type),
			KeyPointer:  "/id",
			KeyType:     "string",
			FromPointer: "/from",
			FromKeyType: "string",
			ToPointer:   "/to",
			ToKeyType:   "string",
			Label:       spec.Type,
			Directed:    &directed,
			Properties:  edgeProps,
		})
	}

	return &config.CosmosConfig{
		Database: dbName,
		Mode:     "nosql",
		PageSize: pageSize,
		Nodes:    nodes,
		Edges:    edges,
	}
}
