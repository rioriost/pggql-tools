// SPDX-License-Identifier: MIT
package cosmos

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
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

// Each scan uses a new reader and a JSON round trip for the persisted cursor.
// Range 0 has a pending page while range 1 changes its page boundaries twice.
func TestEdgeResumeAcrossShortenedPages(t *testing.T) {
	type page struct{ ids, next string }
	type scanEnd int
	const (
		interrupt scanEnd = iota
		exhausted
		truncated
	)
	for _, mode := range []string{"nosql", "gremlin"} {
		t.Run(mode, func(t *testing.T) {
			scan := func(start *model.Cursor, pages map[string]page, want string, end scanEnd) *model.Cursor {
				t.Helper()
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					token := req.Header.Get("x-ms-continuation")
					p, ok := pages[token]
					if req.Header.Get("x-ms-documentdb-partitionkeyrangeid") == "0" {
						p, ok = map[string]page{"": {"x", "tail"}, "tail": {"z", ""}}[token]
					}
					if !ok {
						t.Errorf("unexpected continuation %q", token)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if p.next != "" {
						w.Header().Set("x-ms-continuation", p.next)
					}
					docs := make([]map[string]any, 0, len(p.ids))
					for _, id := range p.ids {
						doc := map[string]any{"id": string(id), "label": "L", "from": "u", "to": "v"}
						if mode == "gremlin" {
							doc = map[string]any{"id": string(id), "label": "L", "_isEdge": true, "_vertexId": "u", "_sink": "v"}
						}
						docs = append(docs, doc)
					}
					json.NewEncoder(w).Encode(map[string]any{"Documents": docs})
				}))
				defer srv.Close()
				r := &Reader{
					mode: mode, endpoint: srv.URL, database: "db", key: "dGVzdA==", rawHTTPClient: srv.Client(),
					edgeUnits: []cosmosScanUnit{{container: "c", pkRangeID: "0"}, {container: "c", pkRangeID: "1"}},
					edgeMappings: []config.CosmosEdgeMapping{{
						KeyPointer: "/id", LabelPointer: "/label", FromPointer: "/from", ToPointer: "/to",
					}},
				}
				ctx := context.Background()
				it, err := r.OpenEdges(ctx, start)
				if err != nil {
					t.Fatal(err)
				}
				defer it.Close()
				var last model.Cursor
				for _, id := range want {
					rec, ok, err := it.Next(ctx)
					if err != nil || !ok || rec.Key.String() != model.NewUTF8Key(model.KindEdge, "", string(id)).String() {
						t.Fatalf("want edge %c, got %v (ok=%v, err=%v)", id, rec.Key, ok, err)
					}
					last = rec.Cursor
				}
				switch end {
				case truncated:
					if _, ok, err := it.Next(ctx); ok || err == nil || !strings.Contains(err.Error(), "before the first unread document") {
						t.Fatalf("expected missing unread edge error, got ok=%v err=%v", ok, err)
					}
					return nil
				case exhausted:
					if _, ok, err := it.Next(ctx); ok || err != nil {
						t.Fatalf("unexpected tail ok=%v err=%v", ok, err)
					}
					return nil
				case interrupt:
					consumed, _ := tokenInt(last.Token["consumed"])
					pageLen, _ := tokenInt(last.Token["pageLen"])
					if consumed <= 0 || consumed >= pageLen {
						t.Fatalf("expected partial page cursor, got %d/%d", consumed, pageLen)
					}
				}
				raw, err := json.Marshal(last)
				if err != nil {
					t.Fatal(err)
				}
				var saved model.Cursor
				if err := json.Unmarshal(raw, &saved); err != nil {
					t.Fatal(err)
				}
				return &saved
			}

			first := scan(nil, map[string]page{"": {"abcdef", ""}}, "xabc", interrupt)
			second := scan(first, map[string]page{
				"": {"a", "empty1"}, "empty1": {"", "empty2"}, "empty2": {"", "short"},
				"short": {"b", "rest"}, "rest": {"cdef", ""},
			}, "d", interrupt)
			// The second checkpoint is two documents into [c,d,e,f].
			scan(second, map[string]page{
				"rest": {"cd", "empty"}, "empty": {"", "last"}, "last": {"ef", ""},
			}, "efz", exhausted)
			// Reaching the exact skip count does not imply a clean EOF.
			scan(second, map[string]page{"rest": {"cd", "empty"}, "empty": {"", ""}}, "", truncated)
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
