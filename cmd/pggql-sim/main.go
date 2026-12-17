// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/rioriost/pggql-tools/internal/prodsim/configs"
	"github.com/rioriost/pggql-tools/internal/prodsim/fixture"
	"github.com/rioriost/pggql-tools/internal/prodsim/rangedigest"
	"github.com/rioriost/pggql-tools/internal/prodsim/seed"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(os.Stderr, "pggql-sim: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stderr)
		return errors.New("subcommand is required")
	}

	switch args[0] {
	case "fixturegen":
		return runFixtureGen(ctx, args[1:], stdout, stderr)
	case "verify-fixture":
		return runVerifyFixture(args[1:], stdout, stderr)
	case "seed":
		return runSeed(ctx, args[1:], stdout, stderr)
	case "gen-config":
		return runGenConfig(args[1:], stdout, stderr)
	case "rangedigest":
		return runRangeDigest(ctx, args[1:], stdout, stderr)
	case "-h", "--help", "help":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `Usage: pggql-sim <subcommand> [flags]

Subcommands:
  fixturegen      Generate deterministic supply-chain CSV fixtures (tiny, p0, p1, p2, p3) or 1% deltas
  verify-fixture  Verify a fixture manifest.json against on-disk CSV shards
  seed            Seed a source database (postgres, age, neo4j, cosmos, gremlin) from a fixture
  gen-config      Generate a pggql-tools JobConfig YAML/JSON for a source kind
  rangedigest     Compute or compare 100k-row range-leaf Merkle digests (fixture, target, compare)
`)
}

func runFixtureGen(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("fixturegen", flag.ContinueOnError)
	fs.SetOutput(stderr)

	phase := fs.String("phase", string(fixture.PhaseTiny), "Fixture phase (tiny, p0, p1, p2, p3)")
	scaleAlias := fs.String("scale", "", "Alias for --phase (tiny, p0, p1, p2, p3)")
	outDir := fs.String("output", "", "Output directory")
	outAlias := fs.String("out", "", "Alias for --output")
	outDirAlias := fs.String("out-dir", "", "Alias for --output")
	fixtureDirAlias := fs.String("fixture-dir", "", "Alias for --output")
	shards := fs.Int("shards", 4, "Shards per vertex label / edge type")
	workers := fs.Int("workers", 0, "Parallel shard workers (0 = GOMAXPROCS)")
	seedVal := fs.Uint64("seed", fixture.DefaultSeed, "Deterministic PRNG seed")
	baseDir := fs.String("base", "", "Base fixture directory or manifest.json when generating a 1% delta")
	deltaKind := fs.String("delta", "", "Delta kind (append_1pct or upsert_1pct)")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*scaleAlias) != "" {
		*phase = strings.ToLower(strings.TrimSpace(*scaleAlias))
	} else {
		*phase = strings.ToLower(strings.TrimSpace(*phase))
	}
	for _, candidate := range []*string{outAlias, outDirAlias, fixtureDirAlias} {
		if strings.TrimSpace(*outDir) == "" && strings.TrimSpace(*candidate) != "" {
			*outDir = strings.TrimSpace(*candidate)
		}
	}
	if strings.TrimSpace(*outDir) == "" {
		return errors.New("--output is required")
	}

	var (
		manifest fixture.Manifest
		err      error
	)
	if strings.TrimSpace(*deltaKind) != "" {
		if strings.TrimSpace(*baseDir) == "" {
			return errors.New("--base is required when --delta is set")
		}
		manifest, err = fixture.GenerateDelta(ctx, *baseDir, *outDir, fixture.DeltaKind(*deltaKind))
	} else {
		w := *workers
		if w <= 0 {
			w = runtime.GOMAXPROCS(0)
			if w < 1 {
				w = 1
			}
			if w > 256 {
				w = 256
			}
		}
		manifest, err = fixture.Generate(ctx, fixture.GenerateConfig{
			Phase:   fixture.Phase(*phase),
			Output:  *outDir,
			Shards:  *shards,
			Workers: w,
			Seed:    *seedVal,
		})
	}
	if err != nil {
		return err
	}

	return writeJSON(stdout, map[string]any{
		"status":       "OK",
		"phase":        manifest.Plan.Phase,
		"output":       *outDir,
		"vertex_total": manifest.Plan.VertexTotal,
		"edge_total":   manifest.Plan.EdgeTotal,
		"root_sha256":  manifest.RootSHA256,
	})
}

func runVerifyFixture(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("verify-fixture", flag.ContinueOnError)
	fs.SetOutput(stderr)

	fixturePath := fs.String("fixture", "", "Fixture directory or manifest.json path")
	manifestAlias := fs.String("manifest", "", "Alias for --fixture")
	fixtureDirAlias := fs.String("fixture-dir", "", "Alias for --fixture")
	if err := fs.Parse(args); err != nil {
		return err
	}
	target := strings.TrimSpace(*fixturePath)
	if target == "" {
		target = strings.TrimSpace(*manifestAlias)
	}
	if target == "" {
		target = strings.TrimSpace(*fixtureDirAlias)
	}
	if target == "" && fs.NArg() > 0 {
		target = fs.Arg(0)
	}
	if target == "" {
		return errors.New("--fixture is required")
	}

	manifest, err := fixture.Verify(target)
	if err != nil {
		return err
	}
	return writeJSON(stdout, map[string]any{
		"status":       "PASS",
		"phase":        manifest.Plan.Phase,
		"vertex_total": manifest.Plan.VertexTotal,
		"edge_total":   manifest.Plan.EdgeTotal,
		"files":        len(manifest.Files),
		"root_sha256":  manifest.RootSHA256,
	})
}

func runSeed(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	fs.SetOutput(stderr)

	kind := fs.String("kind", "", "Target source kind to seed (postgres, age, neo4j, neo4j-admin-script, cosmos, gremlin)")
	sourceAlias := fs.String("source", "", "Alias for --kind")
	fixtureDir := fs.String("fixture", "", "Fixture directory or manifest.json")
	fixtureDirAlias := fs.String("fixture-dir", "", "Alias for --fixture")
	dsn := fs.String("dsn", "", "PostgreSQL/AGE DSN")
	schemaName := fs.String("schema", seed.DefaultPostgresSchema, "PostgreSQL source schema name")
	graphName := fs.String("graph", seed.DefaultAGEGraphName, "Apache AGE graph name")
	uri := fs.String("uri", "", "Neo4j Bolt URI or Cosmos DB endpoint")
	endpointAlias := fs.String("endpoint", "", "Alias for --uri")
	user := fs.String("user", "neo4j", "Neo4j username")
	pass := fs.String("password", "", "Neo4j password")
	auth := fs.String("auth", "", "Optional user:password override for Neo4j")
	database := fs.String("database", "", "Neo4j or Cosmos DB database name")
	container := fs.String("container", "graph", "Cosmos DB container name")
	key := fs.String("key", "", "Cosmos DB account key")
	batchSize := fs.Int("batch-size", seed.DefaultNeo4jBatchSize, "Neo4j UNWIND batch size")
	workers := fs.Int("workers", 0, "Parallel workers for Cosmos DB seeding")
	outScript := fs.String("output-script", "", "Output path for neo4j-admin import script")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*kind) == "" && strings.TrimSpace(*sourceAlias) != "" {
		*kind = strings.TrimSpace(*sourceAlias)
	}
	if strings.TrimSpace(*fixtureDir) == "" && strings.TrimSpace(*fixtureDirAlias) != "" {
		*fixtureDir = strings.TrimSpace(*fixtureDirAlias)
	}
	if strings.TrimSpace(*uri) == "" && strings.TrimSpace(*endpointAlias) != "" {
		*uri = strings.TrimSpace(*endpointAlias)
	}
	if strings.TrimSpace(*auth) != "" {
		if u, p, ok := strings.Cut(strings.TrimSpace(*auth), ":"); ok {
			*user = u
			*pass = p
		}
	}
	if strings.TrimSpace(*fixtureDir) == "" {
		return errors.New("--fixture is required")
	}

	normKind := strings.ToLower(strings.TrimSpace(*kind))
	switch normKind {
	case "postgres", "pg":
		if err := seed.SeedPostgresSchema(ctx, *dsn, *schemaName, *fixtureDir); err != nil {
			return err
		}
	case "age":
		if err := seed.SeedAGE(ctx, *dsn, *graphName, *fixtureDir); err != nil {
			return err
		}
	case "neo4j", "neo4j44", "neo4j526":
		db := strings.TrimSpace(*database)
		if db == "" {
			db = "neo4j"
		}
		if err := seed.SeedNeo4j(ctx, *uri, *user, *pass, db, *fixtureDir, *batchSize); err != nil {
			return err
		}
	case "neo4j-admin-script":
		if strings.TrimSpace(*outScript) == "" {
			return errors.New("--output-script is required for neo4j-admin-script")
		}
		if err := seed.WriteNeo4jAdminImportScript(*fixtureDir, *outScript); err != nil {
			return err
		}
	case "cosmos", "nosql":
		db := strings.TrimSpace(*database)
		if db == "" {
			db = "sim_cosmos_db"
		}
		c := strings.TrimSpace(*container)
		if c == "" || c == "graph" {
			c = "nosql_graph"
		}
		k := strings.TrimSpace(*key)
		if k == "" {
			k = strings.TrimSpace(os.Getenv("PGGQL_SOURCE_COSMOS_KEY"))
		}
		if err := seed.SeedCosmos(ctx, *uri, k, db, c, "nosql", *fixtureDir, *workers); err != nil {
			return err
		}
	case "gremlin":
		db := strings.TrimSpace(*database)
		if db == "" {
			db = "sim_cosmos_db"
		}
		c := strings.TrimSpace(*container)
		if c == "" || c == "graph" {
			c = "gremlin_graph"
		}
		k := strings.TrimSpace(*key)
		if k == "" {
			k = strings.TrimSpace(os.Getenv("PGGQL_SOURCE_COSMOS_KEY"))
		}
		if err := seed.SeedCosmos(ctx, *uri, k, db, c, "gremlin", *fixtureDir, *workers); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported --kind %q", *kind)
	}

	return writeJSON(stdout, map[string]any{
		"status":  "OK",
		"kind":    normKind,
		"fixture": *fixtureDir,
	})
}

func runGenConfig(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("gen-config", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var opts configs.Options
	var outPath, outAlias, sourceAlias, fixtureDirAlias, graphAlias string
	fs.StringVar(&opts.SourceKind, "kind", "", "Source kind (csv, postgres, age, neo4j, neo4j44, neo4j526, cosmos, gremlin)")
	fs.StringVar(&sourceAlias, "source", "", "Alias for --kind")
	fs.StringVar(&opts.JobID, "job-id", "", "Job ID")
	fs.StringVar(&opts.Dataset, "dataset", "", "Dataset identifier")
	fs.StringVar(&opts.Snapshot, "snapshot", "", "Snapshot identifier")
	fs.StringVar(&opts.FixtureDir, "fixture", ".", "Fixture directory (for csv source)")
	fs.StringVar(&fixtureDirAlias, "fixture-dir", "", "Alias for --fixture")
	fs.StringVar(&opts.SourceDSNEnv, "source-dsn-env", "", "Source DSN env var name")
	fs.StringVar(&opts.SourceURIEnv, "source-uri-env", "", "Source URI/endpoint env var name")
	fs.StringVar(&opts.SourceAuthEnv, "source-auth-env", "", "Source auth/key env var name")
	fs.StringVar(&opts.SourceDatabase, "source-database", "", "Source database name")
	fs.StringVar(&opts.SourceSchema, "source-schema", "", "Source PostgreSQL schema name")
	fs.StringVar(&opts.SourceGraph, "source-graph", "", "Source AGE graph name")
	fs.StringVar(&opts.CosmosContainer, "cosmos-container", "", "Source Cosmos container name")
	fs.StringVar(&opts.TargetDSNEnv, "target-dsn-env", "PGGQL_TARGET_DSN", "Target pggql PostgreSQL DSN env var")
	fs.StringVar(&opts.TargetGraph, "target-graph", "", "Target pggql graph name")
	fs.StringVar(&graphAlias, "graph", "", "Alias for --target-graph")
	fs.StringVar(&opts.StorageSchema, "storage-schema", "", "Target pggql storage schema override")
	fs.StringVar(&opts.VerifyMode, "verify", "full", "Verify mode (none, summary, sampled, full)")
	fs.IntVar(&opts.BatchRows, "batch-rows", 10000, "Batch rows")
	fs.IntVar(&opts.CheckpointPages, "checkpoint-pages", 1, "Checkpoint pages")
	fs.StringVar(&outPath, "output", "", "Output file path (.yaml or .json); stdout if omitted")
	fs.StringVar(&outAlias, "out", "", "Alias for --output")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(opts.SourceKind) == "" && strings.TrimSpace(sourceAlias) != "" {
		opts.SourceKind = strings.TrimSpace(sourceAlias)
	}
	if strings.TrimSpace(fixtureDirAlias) != "" {
		opts.FixtureDir = strings.TrimSpace(fixtureDirAlias)
	}
	if strings.TrimSpace(opts.TargetGraph) == "" && strings.TrimSpace(graphAlias) != "" {
		opts.TargetGraph = strings.TrimSpace(graphAlias)
	}
	if strings.TrimSpace(outPath) == "" && strings.TrimSpace(outAlias) != "" {
		outPath = strings.TrimSpace(outAlias)
	}

	cfg, err := configs.GenerateJobConfig(opts)
	if err != nil {
		return err
	}
	if strings.TrimSpace(outPath) != "" {
		if err := configs.WriteJobConfig(outPath, cfg); err != nil {
			return err
		}
		return writeJSON(stdout, map[string]any{
			"status":       "OK",
			"source_kind":  cfg.Source.Kind,
			"dataset":      cfg.Source.Dataset,
			"target_graph": cfg.Target.Graph,
			"output":       outPath,
		})
	}
	return writeJSON(stdout, cfg)
}

func runRangeDigest(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "fixture":
			return runRangeDigestFixture(ctx, args[1:], stdout, stderr)
		case "target":
			return runRangeDigestTarget(ctx, args[1:], stdout, stderr)
		case "compare":
			return runRangeDigestCompare(ctx, args[1:], stdout, stderr)
		}
	}
	return runRangeDigestCompare(ctx, args, stdout, stderr)
}

func runRangeDigestFixture(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("rangedigest fixture", flag.ContinueOnError)
	fs.SetOutput(stderr)

	fixtureDir := fs.String("fixture", "", "Fixture directory or manifest.json")
	rangeRows := fs.Int64("range-rows", rangedigest.DefaultRangeRows, "Rows per range leaf")
	outPath := fs.String("output", "", "Optional output JSON file path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*fixtureDir) == "" {
		return errors.New("--fixture is required")
	}
	m, err := rangedigest.FixtureManifest(ctx, *fixtureDir, *rangeRows)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*outPath) != "" {
		if err := writeJSONFile(*outPath, m); err != nil {
			return err
		}
	}
	return writeJSON(stdout, m)
}

func runRangeDigestTarget(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("rangedigest target", flag.ContinueOnError)
	fs.SetOutput(stderr)

	dsn := fs.String("dsn", "", "Target pggql PostgreSQL DSN")
	fixtureDir := fs.String("fixture", "", "Fixture directory or manifest.json")
	graphName := fs.String("graph", "", "Target pggql graph name")
	jobID := fs.String("job-id", "", "Migration job ID")
	rangeRows := fs.Int64("range-rows", rangedigest.DefaultRangeRows, "Rows per range leaf")
	outPath := fs.String("output", "", "Optional output JSON file path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*dsn) == "" || strings.TrimSpace(*fixtureDir) == "" {
		return errors.New("--dsn and --fixture are required")
	}
	m, err := rangedigest.TargetManifest(ctx, *dsn, *fixtureDir, *graphName, *jobID, *rangeRows)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*outPath) != "" {
		if err := writeJSONFile(*outPath, m); err != nil {
			return err
		}
	}
	return writeJSON(stdout, m)
}

func runRangeDigestCompare(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("rangedigest compare", flag.ContinueOnError)
	fs.SetOutput(stderr)

	modeIgnore := fs.String("mode", "compare", "Optional mode alias")
	expectedPath := fs.String("expected", "", "Expected manifest JSON file")
	actualPath := fs.String("actual", "", "Actual manifest JSON file")
	dsn := fs.String("dsn", "", "Target pggql PostgreSQL DSN (when computing target digest live)")
	targetDSNAlias := fs.String("target-dsn", "", "Alias for --dsn")
	fixtureDir := fs.String("fixture", "", "Fixture directory or manifest.json")
	fixtureDirAlias := fs.String("fixture-dir", "", "Alias for --fixture")
	manifestAlias := fs.String("manifest", "", "Alias for --fixture")
	graphName := fs.String("graph", "", "Target pggql graph name")
	targetGraphAlias := fs.String("target-graph", "", "Alias for --graph")
	jobID := fs.String("job-id", "", "Migration job ID")
	sourceKind := fs.String("source", "", "Use partition-aware identity for gremlin")
	rangeRows := fs.Int64("range-rows", rangedigest.DefaultRangeRows, "Rows per range leaf")
	outPath := fs.String("output", "", "Optional output comparison JSON file path")
	outAlias := fs.String("out", "", "Alias for --output")
	reportAlias := fs.String("report", "", "Alias for --output")

	if err := fs.Parse(args); err != nil {
		return err
	}
	_ = modeIgnore

	if *dsn == "" && *targetDSNAlias == "" && *actualPath == "" {
		*dsn = os.Getenv("PGGQL_TARGET_DSN")
	}
	if strings.TrimSpace(*dsn) == "" && strings.TrimSpace(*targetDSNAlias) != "" {
		*dsn = strings.TrimSpace(*targetDSNAlias)
	}
	for _, candidate := range []*string{fixtureDirAlias, manifestAlias} {
		if strings.TrimSpace(*fixtureDir) == "" && strings.TrimSpace(*candidate) != "" {
			*fixtureDir = strings.TrimSpace(*candidate)
		}
	}
	if strings.TrimSpace(*graphName) == "" && strings.TrimSpace(*targetGraphAlias) != "" {
		*graphName = strings.TrimSpace(*targetGraphAlias)
	}
	for _, candidate := range []*string{outAlias, reportAlias} {
		if strings.TrimSpace(*outPath) == "" && strings.TrimSpace(*candidate) != "" {
			*outPath = strings.TrimSpace(*candidate)
		}
	}

	var (
		expected rangedigest.Manifest
		actual   rangedigest.Manifest
		err      error
	)
	if strings.TrimSpace(*expectedPath) != "" {
		expected, err = readManifestFile(*expectedPath)
		if err != nil {
			return fmt.Errorf("read expected manifest: %w", err)
		}
	} else if strings.TrimSpace(*fixtureDir) != "" {
		expected, err = rangedigest.FixtureManifestForSource(ctx, *fixtureDir, *rangeRows, *sourceKind)
		if err != nil {
			return err
		}
	} else {
		return errors.New("either --expected or --fixture is required")
	}

	if strings.TrimSpace(*actualPath) != "" {
		actual, err = readManifestFile(*actualPath)
		if err != nil {
			return fmt.Errorf("read actual manifest: %w", err)
		}
	} else if strings.TrimSpace(*dsn) != "" && strings.TrimSpace(*fixtureDir) != "" {
		actual, err = rangedigest.TargetManifestForSource(ctx, *dsn, *fixtureDir, *graphName, *jobID, *rangeRows, *sourceKind)
		if err != nil {
			return err
		}
	} else {
		return errors.New("either --actual or (--dsn and --fixture) is required")
	}

	cmp := rangedigest.Compare(expected, actual)
	if strings.TrimSpace(*outPath) != "" {
		if err := writeJSONFile(*outPath, cmp); err != nil {
			return err
		}
	}
	if err := writeJSON(stdout, cmp); err != nil {
		return err
	}
	if cmp.Status != "PASS" {
		return fmt.Errorf("range digest comparison failed: %s", cmp.Mismatch)
	}
	return nil
}

func readManifestFile(path string) (rangedigest.Manifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return rangedigest.Manifest{}, err
	}
	var m rangedigest.Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return rangedigest.Manifest{}, err
	}
	return m, nil
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func writeJSONFile(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(path, raw, 0o644)
}
