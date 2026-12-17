// SPDX-License-Identifier: MIT

package rangedigest

import "errors"

const (
	ManifestVersion  = 1
	CanonicalVersion = "pggql-native-typed-v3-range-v1"
	DefaultRangeRows = int64(100_000)
)

var ErrSourceKeyOrder = errors.New("records are not ordered by ascending source_key")

type Leaf struct {
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	RangeIndex int64  `json:"rangeIndex"`
	StartKey   int64  `json:"startKey"`
	EndKey     int64  `json:"endKey"`
	Rows       int64  `json:"rows"`
	SHA256     string `json:"sha256"`
}

type Manifest struct {
	Version          int    `json:"version"`
	CanonicalVersion string `json:"canonicalVersion"`
	Source           string `json:"source"`
	FixtureRoot      string `json:"fixtureRoot"`
	TargetGraph      string `json:"targetGraph,omitempty"`
	JobID            string `json:"jobId,omitempty"`
	RangeRows        int64  `json:"rangeRows"`
	RecordCount      int64  `json:"recordCount"`
	Leaves           []Leaf `json:"leaves"`
	RootSHA256       string `json:"rootSha256"`
}

type Comparison struct {
	JobID        string `json:"jobId,omitempty"`
	TargetGraph  string `json:"targetGraph,omitempty"`
	Status       string `json:"status"`
	FixtureRoot  string `json:"fixtureRoot"`
	ExpectedRoot string `json:"expectedRoot"`
	ActualRoot   string `json:"actualRoot"`
	ExpectedRows int64  `json:"expectedRows"`
	ActualRows   int64  `json:"actualRows"`
	LeafCount    int    `json:"leafCount"`
	Mismatch     string `json:"mismatch,omitempty"`
}
