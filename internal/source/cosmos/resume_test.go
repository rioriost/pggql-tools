// SPDX-License-Identifier: MIT
package cosmos

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
)

// The response size may change when the same query is resumed, including
// after a timeout. The persisted cursor points two rows into [a,b,c,d].
func TestResumeAcrossShortenedPages(t *testing.T) {
	for _, tc := range []string{"split", "empty", "truncated"} {
		t.Run(tc, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Header.Get("x-ms-continuation") {
				case "original":
					if tc != "truncated" {
						w.Header().Set("x-ms-continuation", "next")
					}
					if tc == "empty" {
						w.Write([]byte(`{"Documents":[]}`))
					} else {
						w.Write([]byte(`{"Documents":[{"id":"a","label":"L"}]}`))
					}
				case "next":
					if tc == "empty" {
						w.Write([]byte(`{"Documents":[{"id":"a","label":"L"},{"id":"b","label":"L"},{"id":"c","label":"L"},{"id":"d","label":"L"}]}`))
					} else {
						w.Write([]byte(`{"Documents":[{"id":"b","label":"L"},{"id":"c","label":"L"},{"id":"d","label":"L"}]}`))
					}
				default:
					t.Error("unexpected continuation")
					w.WriteHeader(400)
				}
			}))
			defer srv.Close()
			r := &Reader{
				endpoint: srv.URL, database: "db", key: "dGVzdA==", rawHTTPClient: srv.Client(),
				nodeUnits:    []cosmosScanUnit{{container: "c", pkRangeID: "0"}},
				nodeMappings: []config.CosmosNodeMapping{{KeyPointer: "/id", LabelsPointer: "/label"}},
			}
			ctx := context.Background()
			cursor := buildCosmosPageCursor("snapshot", model.PhaseNodes, 0, "b", model.NewUTF8Key(model.KindNode, "", "b"), true, "original", false, "", 2, 4, nil)
			it, err := r.OpenNodes(ctx, &cursor)
			if err != nil {
				t.Fatal(err)
			}
			defer it.Close()
			if tc == "truncated" {
				if _, ok, err := it.Next(ctx); ok || err == nil {
					t.Fatal("source ended before checkpoint without an error")
				}
				return
			}
			for _, id := range []string{"c", "d"} {
				rec, ok, err := it.Next(ctx)
				if err != nil || !ok || rec.Key.String() != model.NewUTF8Key(model.KindNode, "", id).String() {
					t.Fatalf("want %s, got %v (ok=%v, err=%v)", id, rec.Key, ok, err)
				}
			}
			if _, ok, err := it.Next(ctx); ok || err != nil {
				t.Fatalf("unexpected tail ok=%v err=%v", ok, err)
			}
		})
	}
}

func TestCosmosRejectsMissingResultSet(t *testing.T) {
	for _, response := range []string{`{}`, `{"Documents":null}`, `{"Documents":[]}`} {
		t.Run(response, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(response)) }))
			defer srv.Close()
			r := &Reader{endpoint: srv.URL, database: "db", key: "dGVzdA==", rawHTTPClient: srv.Client()}
			_, queryErr := r.fetchCosmosPKRangePage(context.Background(), "c", "0", "", nil, "", false, "")
			_, countErr := r.queryPKRangeCount(context.Background(), "c", "0", "SELECT VALUE COUNT(1) FROM c", nil)
			ok := response == `{"Documents":[]}`
			if (queryErr == nil) != ok || (countErr == nil) != ok {
				t.Fatalf("response %s returned query error %v and count error %v", response, queryErr, countErr)
			}
		})
	}
}

func TestCosmosCanceledIteratorDoesNotYieldBufferedRecords(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	nodes := nodeIterator{buffer: make([]model.NodeRecord, 1)}
	if _, ok, err := nodes.Next(ctx); ok || err != context.Canceled {
		t.Errorf("canceled nodes: ok=%t err=%v", ok, err)
	}
	edges := edgeIterator{buffer: make([]model.EdgeRecord, 1)}
	if _, ok, err := edges.Next(ctx); ok || err != context.Canceled {
		t.Errorf("canceled edges: ok=%t err=%v", ok, err)
	}
}
