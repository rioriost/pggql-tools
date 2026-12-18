//go:build simfault

// SPDX-License-Identifier: MIT
package cosmos

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/rioriost/pggql-tools/internal/simfault"
)

// Model the next retry falling after the F2 window. No network request is made.
type restoredReader struct{ attempts int }

func (r *restoredReader) RoundTrip(req *http.Request) (*http.Response, error) {
	r.attempts++
	if r.attempts == 1 {
		return newShardedCosmosRoundTripper(1).RoundTrip(req)
	}
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: make(http.Header), Request: req}, nil
}

func TestReaderOutageEscapesRetryLoops(t *testing.T) {
	for _, transport := range []string{"rest", "sdk"} {
		t.Run(transport, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("PRODSIM_F2_JOB", "trial")
			t.Setenv("PRODSIM_ROUTE_DIR", dir)
			if err := os.WriteFile(filepath.Join(dir, "F2.offline"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			simulated := &restoredReader{}
			client := &http.Client{Transport: simulated}
			ctx := context.Background()
			const endpoint = "https://example.invalid"
			var err error
			if transport == "rest" {
				reader := &Reader{rawHTTPClient: client, key: "dGVzdA=="}
				_, _, err = reader.doCosmosREST(ctx, http.MethodGet, "docs", "test", endpoint, nil, nil)
			} else {
				pipeline := runtime.NewPipeline("test", "v1.0.0", runtime.PipelineOptions{}, &policy.ClientOptions{
					Transport: client, Retry: policy.RetryOptions{MaxRetries: 1, RetryDelay: time.Millisecond},
				})
				req, e := runtime.NewRequest(ctx, http.MethodGet, endpoint)
				if e != nil {
					t.Fatal(e)
				}
				_, err = pipeline.Do(req)
			}
			ack, readErr := os.ReadFile(filepath.Join(dir, "F2.blocked"))
			if readErr != nil || string(ack) != "trial" {
				t.Fatal("reader missed F2")
			}
			if !simfault.IsReaderOffline(err) || simulated.attempts != 1 {
				t.Fatalf("outage masked by retry: %d requests, err=%v", simulated.attempts, err)
			}
			if _, ok := cosmosRetryDelay(err, 0); ok {
				t.Fatal("outer retry masked F2")
			}
		})
	}
	if _, ok := cosmosRESTRetryDelay(0, nil, errors.New("connection reset"), 0); !ok {
		t.Fatal("real transient errors must still retry")
	}
	if _, ok := cosmosRESTRetryDelay(429, nil, nil, 0); !ok {
		t.Fatal("real throttles must still retry")
	}
}
