package report

import (
	"encoding/hex"
	"encoding/json"
	"io"
	"time"

	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/pipeline"
	"github.com/rioriost/pggql-tools/internal/verify"
)

type PlanReport struct {
	APIVersion        string         `json:"apiVersion"`
	Command           string         `json:"command"`
	PlanHash          string         `json:"planHash"`
	NumericRuleVer    string         `json:"numericRuleVersion"`
	CreatedAt         string         `json:"createdAt"`
	SourceKind        string         `json:"sourceKind"`
	Dataset           string         `json:"dataset"`
	Snapshot          string         `json:"snapshot"`
	SourceFingerprint string         `json:"sourceFingerprint"`
	TargetGraph       string         `json:"targetGraph"`
	EstimatedNodes    int64          `json:"estimatedNodes"`
	EstimatedEdges    int64          `json:"estimatedEdges"`
	SupportsResume    bool           `json:"supportsResume"`
	TargetPreflight   map[string]any `json:"targetPreflight,omitempty"`
	PlanPath          string         `json:"planPath,omitempty"`
}

type LoadReport struct {
	APIVersion             string `json:"apiVersion"`
	Command                string `json:"command"`
	JobID                  string `json:"jobId"`
	PlanHash               string `json:"planHash,omitempty"`
	TargetGraph            string `json:"targetGraph"`
	ShadowGraph            string `json:"shadowGraph"`
	StorageSchema          string `json:"storageSchema"`
	State                  string `json:"state"`
	NodeBatches            int64  `json:"nodeBatches"`
	NodeRows               int64  `json:"nodeRows"`
	SkippedNodeBatches     int64  `json:"skippedNodeBatches"`
	EdgeBatches            int64  `json:"edgeBatches"`
	EdgeRows               int64  `json:"edgeRows"`
	SkippedEdgeBatches     int64  `json:"skippedEdgeBatches"`
	CompactedAdjacencyRows int    `json:"compactedAdjacencyRows"`
	WriterWorkers          int    `json:"writerWorkers"`
	FinalizeMs             int64  `json:"finalizeMs"`
	DurationMs             int64  `json:"durationMs"`

	PhaseNs map[string]time.Duration `json:"phaseNs,omitempty"`
}

type StatusReport struct {
	APIVersion     string        `json:"apiVersion"`
	Command        string        `json:"command"`
	JobID          string        `json:"jobId"`
	PlanHash       string        `json:"planHash"`
	SourceURI      string        `json:"sourceUri"`
	TargetGraph    string        `json:"targetGraph"`
	ShadowGraph    string        `json:"shadowGraph"`
	StorageSchema  string        `json:"storageSchema"`
	State          string        `json:"state"`
	LastNodeBatch  int64         `json:"lastNodeBatch"`
	LastNodeCursor *model.Cursor `json:"lastNodeCursor,omitempty"`
	LastEdgeBatch  int64         `json:"lastEdgeBatch"`
	LastEdgeCursor *model.Cursor `json:"lastEdgeCursor,omitempty"`
	UpdatedAt      string        `json:"updatedAt"`
}

type VerifyReport struct {
	APIVersion    string             `json:"apiVersion"`
	Command       string             `json:"command"`
	JobID         string             `json:"jobId"`
	TargetGraph   string             `json:"targetGraph"`
	ShadowGraph   string             `json:"shadowGraph"`
	StorageSchema string             `json:"storageSchema"`
	Status        string             `json:"status"`
	Passed        bool               `json:"passed"`
	Tier1         verify.Tier1Result `json:"tier1"`
	Tier2         verify.Tier2Result `json:"tier2"`
	Tier3         verify.Tier3Result `json:"tier3"`
	Mismatches    []string           `json:"mismatches,omitempty"`
	DurationMs    int64              `json:"durationMs"`

	PhaseNs map[string]time.Duration `json:"phaseNs,omitempty"`
}

type PublishReport struct {
	APIVersion    string `json:"apiVersion"`
	Command       string `json:"command"`
	JobID         string `json:"jobId"`
	TargetGraph   string `json:"targetGraph"`
	ShadowGraph   string `json:"shadowGraph"`
	StorageSchema string `json:"storageSchema"`
	State         string `json:"state"`
	AppRole       string `json:"appRole,omitempty"`
	UpdatedAt     string `json:"updatedAt"`
}

func NewPlanReport(doc *config.PlanDocument, planPath string) *PlanReport {
	if doc == nil {
		return &PlanReport{
			APIVersion: config.CurrentAPIVersion,
			Command:    "plan",
			PlanPath:   planPath,
		}
	}
	return &PlanReport{
		APIVersion:        config.CurrentAPIVersion,
		Command:           "plan",
		PlanHash:          doc.PlanHash,
		NumericRuleVer:    doc.NumericRuleVer,
		CreatedAt:         doc.CreatedAt,
		SourceKind:        doc.Config.Source.Kind,
		Dataset:           doc.Config.Source.Dataset,
		Snapshot:          doc.Config.Source.Snapshot,
		SourceFingerprint: doc.SourceFingerprint,
		TargetGraph:       doc.Config.Target.Graph,
		EstimatedNodes:    doc.EstimatedNodes,
		EstimatedEdges:    doc.EstimatedEdges,
		SupportsResume:    doc.SupportsResume,
		TargetPreflight:   doc.TargetPreflight,
		PlanPath:          planPath,
	}
}

func NewLoadReport(command string, stats *pipeline.RunStats, planHash string) *LoadReport {
	if command == "" {
		command = "load"
	}
	if stats == nil {
		return &LoadReport{
			APIVersion: config.CurrentAPIVersion,
			Command:    command,
			PlanHash:   planHash,
		}
	}
	return &LoadReport{
		APIVersion:             config.CurrentAPIVersion,
		Command:                command,
		JobID:                  stats.JobID,
		PlanHash:               planHash,
		TargetGraph:            stats.TargetGraph,
		ShadowGraph:            stats.ShadowGraph,
		StorageSchema:          stats.StorageSchema,
		State:                  stats.State,
		NodeBatches:            stats.NodeBatches,
		NodeRows:               stats.NodeRows,
		SkippedNodeBatches:     stats.SkippedNodeBatches,
		EdgeBatches:            stats.EdgeBatches,
		EdgeRows:               stats.EdgeRows,
		SkippedEdgeBatches:     stats.SkippedEdgeBatches,
		CompactedAdjacencyRows: stats.CompactedAdjacencyRows,
		WriterWorkers:          stats.WriterWorkers,
		FinalizeMs:             stats.FinalizeDuration.Milliseconds(),
		PhaseNs:                stats.PhaseNs,
		DurationMs:             stats.Duration.Milliseconds(),
	}
}

func NewStatusReport(job *ledger.JobRecord) *StatusReport {
	if job == nil {
		return &StatusReport{
			APIVersion: config.CurrentAPIVersion,
			Command:    "status",
		}
	}
	return &StatusReport{
		APIVersion:     config.CurrentAPIVersion,
		Command:        "status",
		JobID:          job.JobID,
		PlanHash:       hex.EncodeToString(job.PlanSHA256),
		SourceURI:      job.SourceURI,
		TargetGraph:    job.TargetGraph,
		ShadowGraph:    job.ShadowGraph,
		StorageSchema:  job.StorageSchema,
		State:          job.State,
		LastNodeBatch:  job.LastNodeBatch,
		LastNodeCursor: job.LastNodeCursor,
		LastEdgeBatch:  job.LastEdgeBatch,
		LastEdgeCursor: job.LastEdgeCursor,
		UpdatedAt:      job.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

func NewVerifyReport(res *verify.Result) *VerifyReport {
	if res == nil {
		return &VerifyReport{
			APIVersion: config.CurrentAPIVersion,
			Command:    "verify",
			Status:     verify.StatusIncomplete,
		}
	}
	return &VerifyReport{
		APIVersion:    config.CurrentAPIVersion,
		Command:       "verify",
		JobID:         res.JobID,
		TargetGraph:   res.TargetGraph,
		ShadowGraph:   res.ShadowGraph,
		StorageSchema: res.StorageSchema,
		Status:        res.Status,
		Passed:        res.Passed,
		Tier1:         res.Tier1,
		Tier2:         res.Tier2,
		Tier3:         res.Tier3,
		Mismatches:    res.Mismatches,
		PhaseNs:       res.PhaseNs,
		DurationMs:    res.Duration.Milliseconds(),
	}
}

func NewPublishReport(job *ledger.JobRecord, appRole string) *PublishReport {
	if job == nil {
		return &PublishReport{
			APIVersion: config.CurrentAPIVersion,
			Command:    "publish",
			AppRole:    appRole,
		}
	}
	return &PublishReport{
		APIVersion:    config.CurrentAPIVersion,
		Command:       "publish",
		JobID:         job.JobID,
		TargetGraph:   job.TargetGraph,
		ShadowGraph:   job.ShadowGraph,
		StorageSchema: job.StorageSchema,
		State:         job.State,
		AppRole:       appRole,
		UpdatedAt:     job.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

// WriteJSON serializes v as indented JSON followed by a newline to w.
func WriteJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}
