package source

import (
	"context"

	"github.com/rioriost/pggql-tools/internal/model"
)

type Inspection struct {
	ExactCounts         bool             `json:"exactCounts,omitempty"`
	Kind                string           `json:"kind"`
	Dataset             string           `json:"dataset"`
	SnapshotFingerprint string           `json:"snapshotFingerprint"`
	EstimatedNodes      int64            `json:"estimatedNodes"`
	EstimatedEdges      int64            `json:"estimatedEdges"`
	UnsupportedTypes    map[string]int64 `json:"unsupportedTypes,omitempty"`
	SupportsResume      bool             `json:"supportsResume"`
	Metadata            map[string]any   `json:"metadata,omitempty"`
}

type NodeIterator interface {
	Next(ctx context.Context) (model.NodeRecord, bool, error)
	Close() error
}

type EdgeIterator interface {
	Next(ctx context.Context) (model.EdgeRecord, bool, error)
	Close() error
}

type Reader interface {
	Inspect(ctx context.Context) (*Inspection, error)
	OpenNodes(ctx context.Context, cursor *model.Cursor) (NodeIterator, error)
	OpenEdges(ctx context.Context, cursor *model.Cursor) (EdgeIterator, error)
	Close() error
}
