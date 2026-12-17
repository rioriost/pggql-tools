package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

const (
	CurrentAPIVersion  = "pggql.tools/v1alpha1"
	NumericRuleVersion = "rc3-numeric-v1"
)

// Exit codes specified in architecture.html Section 10:
const (
	ExitOK               = 0
	ExitInvalidInput     = 2
	ExitResumableStop    = 3
	ExitVerifyFailed     = 4
	ExitVerifyIncomplete = 5
)

var validGraphNameRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

type JobConfig struct {
	APIVersion string        `json:"apiVersion" yaml:"apiVersion"`
	Source     SourceConfig  `json:"source" yaml:"source"`
	Target     TargetConfig  `json:"target" yaml:"target"`
	Mapping    MappingConfig `json:"mapping" yaml:"mapping"`
	Limits     LimitsConfig  `json:"limits" yaml:"limits"`
}

type SourceConfig struct {
	Kind        string          `json:"kind" yaml:"kind"` // neo4j | csv | postgres | age | cosmos
	URIEnv      string          `json:"uriEnv,omitempty" yaml:"uriEnv,omitempty"`
	AuthEnv     string          `json:"authEnv,omitempty" yaml:"authEnv,omitempty"`
	DSNEnv      string          `json:"dsnEnv,omitempty" yaml:"dsnEnv,omitempty"`
	Database    string          `json:"database,omitempty" yaml:"database,omitempty"`
	Dataset     string          `json:"dataset" yaml:"dataset"`
	Snapshot    string          `json:"snapshot" yaml:"snapshot"`
	Consistency string          `json:"consistency" yaml:"consistency"` // frozen | snapshot | immutable
	NodeKey     string          `json:"nodeKey,omitempty" yaml:"nodeKey,omitempty"`
	EdgeKey     string          `json:"edgeKey,omitempty" yaml:"edgeKey,omitempty"`
	Neo4j       *Neo4jConfig    `json:"neo4j,omitempty" yaml:"neo4j,omitempty"`
	CSV         *CSVConfig      `json:"csv,omitempty" yaml:"csv,omitempty"`
	Postgres    *PostgresConfig `json:"postgres,omitempty" yaml:"postgres,omitempty"`
	AGE         *AGEConfig      `json:"age,omitempty" yaml:"age,omitempty"`
	Cosmos      *CosmosConfig   `json:"cosmos,omitempty" yaml:"cosmos,omitempty"`
}

type Neo4jConfig struct {
	FetchRows       int      `json:"fetchRows,omitempty" yaml:"fetchRows,omitempty"`
	NodeQuery       string   `json:"nodeQuery,omitempty" yaml:"nodeQuery,omitempty"`
	EdgeQuery       string   `json:"edgeQuery,omitempty" yaml:"edgeQuery,omitempty"`
	NodeLabels      []string `json:"nodeLabels,omitempty" yaml:"nodeLabels,omitempty"`
	EdgeTypes       []string `json:"edgeTypes,omitempty" yaml:"edgeTypes,omitempty"`
	SeekMode        string   `json:"seekMode,omitempty" yaml:"seekMode,omitempty"`
	DirectedDefault *bool    `json:"directedDefault,omitempty" yaml:"directedDefault,omitempty"`
}

type CSVConfig struct {
	Delimiter string           `json:"delimiter,omitempty" yaml:"delimiter,omitempty"`
	NullValue string           `json:"nullValue,omitempty" yaml:"nullValue,omitempty"`
	HasNull   bool             `json:"hasNull,omitempty" yaml:"hasNull,omitempty"`
	Nodes     []CSVNodeMapping `json:"nodes" yaml:"nodes"`
	Edges     []CSVEdgeMapping `json:"edges" yaml:"edges"`
}

type CSVColumnSpec struct {
	Column string `json:"column" yaml:"column"`
	Type   string `json:"type" yaml:"type"` // int64 | decimal | float64 | bool | string
}

type CSVNodeMapping struct {
	Path            string                   `json:"path" yaml:"path"`
	Scope           string                   `json:"scope,omitempty" yaml:"scope,omitempty"`
	KeyColumn       string                   `json:"keyColumn" yaml:"keyColumn"`
	KeyType         string                   `json:"keyType,omitempty" yaml:"keyType,omitempty"` // int64 | string
	Labels          []string                 `json:"labels,omitempty" yaml:"labels,omitempty"`
	LabelsColumn    string                   `json:"labelsColumn,omitempty" yaml:"labelsColumn,omitempty"`
	LabelsSeparator string                   `json:"labelsSeparator,omitempty" yaml:"labelsSeparator,omitempty"`
	Properties      map[string]CSVColumnSpec `json:"properties,omitempty" yaml:"properties,omitempty"`
}

type CSVEdgeMapping struct {
	Path           string                   `json:"path" yaml:"path"`
	Scope          string                   `json:"scope,omitempty" yaml:"scope,omitempty"`
	KeyColumn      string                   `json:"keyColumn" yaml:"keyColumn"`
	KeyType        string                   `json:"keyType,omitempty" yaml:"keyType,omitempty"` // int64 | string
	FromScope      string                   `json:"fromScope,omitempty" yaml:"fromScope,omitempty"`
	FromColumn     string                   `json:"fromColumn" yaml:"fromColumn"`
	FromKeyType    string                   `json:"fromKeyType,omitempty" yaml:"fromKeyType,omitempty"`
	ToScope        string                   `json:"toScope,omitempty" yaml:"toScope,omitempty"`
	ToColumn       string                   `json:"toColumn" yaml:"toColumn"`
	ToKeyType      string                   `json:"toKeyType,omitempty" yaml:"toKeyType,omitempty"`
	Label          string                   `json:"label,omitempty" yaml:"label,omitempty"`
	LabelColumn    string                   `json:"labelColumn,omitempty" yaml:"labelColumn,omitempty"`
	Directed       *bool                    `json:"directed,omitempty" yaml:"directed,omitempty"`
	DirectedColumn string                   `json:"directedColumn,omitempty" yaml:"directedColumn,omitempty"`
	Properties     map[string]CSVColumnSpec `json:"properties,omitempty" yaml:"properties,omitempty"`
}

type PostgresConfig struct {
	ReadMode  string                `json:"readMode,omitempty" yaml:"readMode,omitempty"` // keyset | snapshot
	FetchRows int                   `json:"fetchRows,omitempty" yaml:"fetchRows,omitempty"`
	Nodes     []PostgresNodeMapping `json:"nodes" yaml:"nodes"`
	Edges     []PostgresEdgeMapping `json:"edges" yaml:"edges"`
}

type PostgresNodeMapping struct {
	Scope        string            `json:"scope,omitempty" yaml:"scope,omitempty"`
	Query        string            `json:"query" yaml:"query"`
	KeyColumn    string            `json:"keyColumn" yaml:"keyColumn"`
	Labels       []string          `json:"labels,omitempty" yaml:"labels,omitempty"`
	LabelsColumn string            `json:"labelsColumn,omitempty" yaml:"labelsColumn,omitempty"`
	Properties   map[string]string `json:"properties,omitempty" yaml:"properties,omitempty"`
}

type PostgresEdgeMapping struct {
	Scope          string            `json:"scope,omitempty" yaml:"scope,omitempty"`
	Query          string            `json:"query" yaml:"query"`
	KeyColumn      string            `json:"keyColumn" yaml:"keyColumn"`
	FromScope      string            `json:"fromScope,omitempty" yaml:"fromScope,omitempty"`
	FromColumn     string            `json:"fromColumn" yaml:"fromColumn"`
	ToScope        string            `json:"toScope,omitempty" yaml:"toScope,omitempty"`
	ToColumn       string            `json:"toColumn" yaml:"toColumn"`
	Label          string            `json:"label,omitempty" yaml:"label,omitempty"`
	LabelColumn    string            `json:"labelColumn,omitempty" yaml:"labelColumn,omitempty"`
	Directed       *bool             `json:"directed,omitempty" yaml:"directed,omitempty"`
	DirectedColumn string            `json:"directedColumn,omitempty" yaml:"directedColumn,omitempty"`
	Properties     map[string]string `json:"properties,omitempty" yaml:"properties,omitempty"`
}

type AGEConfig struct {
	GraphName      string   `json:"graphName" yaml:"graphName"`
	FetchRows      int      `json:"fetchRows,omitempty" yaml:"fetchRows,omitempty"`
	LabelsProperty string   `json:"labelsProperty,omitempty" yaml:"labelsProperty,omitempty"`
	ExcludeLabels  []string `json:"excludeLabels,omitempty" yaml:"excludeLabels,omitempty"`
}

type CosmosConfig struct {
	Endpoint    string              `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	EndpointEnv string              `json:"endpointEnv,omitempty" yaml:"endpointEnv,omitempty"`
	Database    string              `json:"database" yaml:"database"`
	PageSize    int                 `json:"pageSize,omitempty" yaml:"pageSize,omitempty"`
	Mode        string              `json:"mode,omitempty" yaml:"mode,omitempty"` // nosql | gremlin
	Gremlin     *CosmosGremlinSpec  `json:"gremlin,omitempty" yaml:"gremlin,omitempty"`
	Nodes       []CosmosNodeMapping `json:"nodes,omitempty" yaml:"nodes,omitempty"`
	Edges       []CosmosEdgeMapping `json:"edges,omitempty" yaml:"edges,omitempty"`
}

type CosmosGremlinSpec struct {
	Container            string            `json:"container" yaml:"container"`
	Containers           []string          `json:"containers,omitempty" yaml:"containers,omitempty"`
	PartitionKeyProperty string            `json:"partitionKeyProperty,omitempty" yaml:"partitionKeyProperty,omitempty"`
	PartitionKeys        []string          `json:"partitionKeys,omitempty" yaml:"partitionKeys,omitempty"`
	PropertyTypes        map[string]string `json:"propertyTypes,omitempty" yaml:"propertyTypes,omitempty"`
}

type CosmosQueryParam struct {
	Name  string `json:"name" yaml:"name"`
	Value any    `json:"value" yaml:"value"`
}

type CosmosPropertySpec struct {
	Pointer string `json:"pointer" yaml:"pointer"`
	Type    string `json:"type,omitempty" yaml:"type,omitempty"` // int64 | decimal | float64 | bool | string
}

type CosmosNodeMapping struct {
	Container     string                        `json:"container" yaml:"container"`
	PartitionKey  string                        `json:"partitionKey,omitempty" yaml:"partitionKey,omitempty"`
	PartitionKeys []string                      `json:"partitionKeys,omitempty" yaml:"partitionKeys,omitempty"`
	Scope         string                        `json:"scope,omitempty" yaml:"scope,omitempty"`
	Query         string                        `json:"query" yaml:"query"`
	Parameters    []CosmosQueryParam            `json:"parameters,omitempty" yaml:"parameters,omitempty"`
	KeyPointer    string                        `json:"keyPointer" yaml:"keyPointer"`
	KeyType       string                        `json:"keyType,omitempty" yaml:"keyType,omitempty"` // int64 | string
	Labels        []string                      `json:"labels,omitempty" yaml:"labels,omitempty"`
	LabelsPointer string                        `json:"labelsPointer,omitempty" yaml:"labelsPointer,omitempty"`
	Properties    map[string]CosmosPropertySpec `json:"properties,omitempty" yaml:"properties,omitempty"`
}

type CosmosEdgeMapping struct {
	Container       string                        `json:"container" yaml:"container"`
	PartitionKey    string                        `json:"partitionKey,omitempty" yaml:"partitionKey,omitempty"`
	PartitionKeys   []string                      `json:"partitionKeys,omitempty" yaml:"partitionKeys,omitempty"`
	Scope           string                        `json:"scope,omitempty" yaml:"scope,omitempty"`
	Query           string                        `json:"query" yaml:"query"`
	Parameters      []CosmosQueryParam            `json:"parameters,omitempty" yaml:"parameters,omitempty"`
	KeyPointer      string                        `json:"keyPointer" yaml:"keyPointer"`
	KeyType         string                        `json:"keyType,omitempty" yaml:"keyType,omitempty"` // int64 | string
	FromScope       string                        `json:"fromScope,omitempty" yaml:"fromScope,omitempty"`
	FromPointer     string                        `json:"fromPointer" yaml:"fromPointer"`
	FromKeyType     string                        `json:"fromKeyType,omitempty" yaml:"fromKeyType,omitempty"`
	ToScope         string                        `json:"toScope,omitempty" yaml:"toScope,omitempty"`
	ToPointer       string                        `json:"toPointer" yaml:"toPointer"`
	ToKeyType       string                        `json:"toKeyType,omitempty" yaml:"toKeyType,omitempty"`
	Label           string                        `json:"label,omitempty" yaml:"label,omitempty"`
	LabelPointer    string                        `json:"labelPointer,omitempty" yaml:"labelPointer,omitempty"`
	Directed        *bool                         `json:"directed,omitempty" yaml:"directed,omitempty"`
	DirectedPointer string                        `json:"directedPointer,omitempty" yaml:"directedPointer,omitempty"`
	Properties      map[string]CosmosPropertySpec `json:"properties,omitempty" yaml:"properties,omitempty"`
}

type TargetConfig struct {
	DSNEnv  string `json:"dsnEnv" yaml:"dsnEnv"`
	Graph   string `json:"graph" yaml:"graph"`
	Mode    string `json:"mode" yaml:"mode"`       // create
	Storage string `json:"storage" yaml:"storage"` // native-typed-v3
	AppRole string `json:"appRole,omitempty" yaml:"appRole,omitempty"`
}

type MappingConfig struct {
	Unsupported string `json:"unsupported" yaml:"unsupported"` // fail
	Labels      string `json:"labels" yaml:"labels"`           // preserve | deduplicate
}

type LimitsConfig struct {
	BatchRows   int   `json:"batchRows" yaml:"batchRows"`
	BatchBytes  int64 `json:"batchBytes" yaml:"batchBytes"`
	MemoryBytes int64 `json:"memoryBytes" yaml:"memoryBytes"`
	Workers     int   `json:"workers,omitempty" yaml:"workers,omitempty"`
}

type PlanDocument struct {
	APIVersion        string         `json:"apiVersion"`
	PlanHash          string         `json:"planHash"`
	NumericRuleVer    string         `json:"numericRuleVersion"`
	CreatedAt         string         `json:"createdAt"`
	Config            JobConfig      `json:"config"`
	SourceFingerprint string         `json:"sourceFingerprint"`
	EstimatedNodes    int64          `json:"estimatedNodes"`
	EstimatedEdges    int64          `json:"estimatedEdges"`
	SupportsResume    bool           `json:"supportsResume"`
	TargetPreflight   map[string]any `json:"targetPreflight"`
}

func LoadJobConfig(path string) (*JobConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	return ParseJobConfig(raw)
}

func ParseJobConfig(raw []byte) (*JobConfig, error) {
	var cfg JobConfig
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("decode job config: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("multiple YAML documents are not allowed")
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *JobConfig) ApplyDefaults() {
	if c.APIVersion == "pggql-tools/v1alpha1" {
		c.APIVersion = CurrentAPIVersion
	}
	if c.Limits.BatchRows == 0 {
		c.Limits.BatchRows = 4096
	}
	if c.Limits.BatchBytes == 0 {
		c.Limits.BatchBytes = 8 * 1024 * 1024
	}
	if c.Limits.MemoryBytes == 0 {
		c.Limits.MemoryBytes = 256 * 1024 * 1024
	}
	if c.Mapping.Unsupported == "" {
		c.Mapping.Unsupported = "fail"
	}
	if c.Mapping.Labels == "" {
		c.Mapping.Labels = "preserve"
	}
	if c.Target.Mode == "" {
		c.Target.Mode = "create"
	}
	if c.Target.Storage == "" {
		c.Target.Storage = "native-typed-v3"
	}
}

func (c *JobConfig) Validate() error {
	if c.APIVersion != CurrentAPIVersion {
		return fmt.Errorf("unsupported apiVersion %q (expected %q)", c.APIVersion, CurrentAPIVersion)
	}
	switch c.Source.Kind {
	case "neo4j", "csv", "postgres", "age", "cosmos":
	default:
		return fmt.Errorf("unsupported source.kind %q", c.Source.Kind)
	}
	if c.Source.Neo4j != nil {
		switch c.Source.Neo4j.SeekMode {
		case "", "auto", "label-index", "id-range":
		default:
			return fmt.Errorf("unsupported source.neo4j.seekMode %q", c.Source.Neo4j.SeekMode)
		}
	}
	if strings.TrimSpace(c.Source.Dataset) == "" {
		return fmt.Errorf("source.dataset is required")
	}
	if strings.TrimSpace(c.Source.Snapshot) == "" {
		return fmt.Errorf("source.snapshot is required")
	}
	if !validGraphNameRe.MatchString(c.Target.Graph) || strings.HasPrefix(c.Target.Graph, "pg_") {
		return fmt.Errorf("invalid target.graph %q: must match ^[a-z][a-z0-9_]{0,47}$ and not start with pg_", c.Target.Graph)
	}
	if strings.TrimSpace(c.Target.DSNEnv) == "" {
		return fmt.Errorf("target.dsnEnv is required")
	}
	if c.Target.Mode != "create" {
		return fmt.Errorf("unsupported target.mode %q (only \"create\" is supported)", c.Target.Mode)
	}
	if c.Target.Storage != "native-typed-v3" {
		return fmt.Errorf("unsupported target.storage %q (only \"native-typed-v3\" is supported)", c.Target.Storage)
	}
	if c.Mapping.Unsupported != "fail" {
		return fmt.Errorf("unsupported mapping.unsupported %q (only \"fail\" is supported)", c.Mapping.Unsupported)
	}
	if c.Mapping.Labels != "preserve" && c.Mapping.Labels != "deduplicate" {
		return fmt.Errorf("unsupported mapping.labels %q", c.Mapping.Labels)
	}
	if c.Limits.BatchRows <= 0 || c.Limits.BatchBytes <= 0 || c.Limits.MemoryBytes < c.Limits.BatchBytes || c.Limits.Workers < 0 {
		return fmt.Errorf("invalid limits configuration")
	}
	return nil
}

func ComputePlanHash(cfg JobConfig, sourceFingerprint string) (string, error) {
	payload := struct {
		Config            JobConfig `json:"config"`
		SourceFingerprint string    `json:"sourceFingerprint"`
		NumericRuleVer    string    `json:"numericRuleVersion"`
	}{
		Config:            cfg,
		SourceFingerprint: sourceFingerprint,
		NumericRuleVer:    NumericRuleVersion,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func NewPlanDocument(cfg JobConfig, sourceFingerprint string, estNodes, estEdges int64, supportsResume bool, preflight map[string]any) (*PlanDocument, error) {
	hash, err := ComputePlanHash(cfg, sourceFingerprint)
	if err != nil {
		return nil, err
	}
	return &PlanDocument{
		APIVersion:        CurrentAPIVersion,
		PlanHash:          hash,
		NumericRuleVer:    NumericRuleVersion,
		CreatedAt:         time.Now().UTC().Format(time.RFC3339Nano),
		Config:            cfg,
		SourceFingerprint: sourceFingerprint,
		EstimatedNodes:    estNodes,
		EstimatedEdges:    estEdges,
		SupportsResume:    supportsResume,
		TargetPreflight:   preflight,
	}, nil
}

func SavePlanDocument(path string, doc *PlanDocument) error {
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o600)
}

func LoadPlanDocument(path string) (*PlanDocument, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc PlanDocument
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode plan %q: %w", path, err)
	}
	if doc.NumericRuleVer != NumericRuleVersion || doc.APIVersion != CurrentAPIVersion {
		return nil, fmt.Errorf("unsupported plan version or numeric rules")
	}
	if err := doc.Config.Validate(); err != nil {
		return nil, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return nil, fmt.Errorf("trailing data in plan")
	}
	expectedHash, err := ComputePlanHash(doc.Config, doc.SourceFingerprint)
	if err != nil {
		return nil, err
	}
	if doc.PlanHash != expectedHash {
		return nil, fmt.Errorf("plan hash mismatch: stored %s != computed %s", doc.PlanHash, expectedHash)
	}
	return &doc, nil
}
