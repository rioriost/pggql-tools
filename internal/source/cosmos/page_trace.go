// SPDX-License-Identifier: MIT
package cosmos

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

// One call covers all attempts to read the same page. Only load processes in
// the live drill opt in. Never log URLs, tokens, query text or error messages.
type pageTrace struct {
	path string
	call uint64
}

var pageCalls atomic.Uint64

func newPageTrace(resource string) pageTrace {
	if resource == "docs" {
		if path := os.Getenv("PGGQL_COSMOS_RETRY_LOG"); path != "" {
			return pageTrace{path, pageCalls.Add(1)}
		}
	}
	return pageTrace{}
}

func (t pageTrace) record(req *http.Request, body []byte, hdr http.Header, status, attempt int, requestErr error, waitStart time.Time, synthetic bool) error {
	if t.path == "" {
		return nil
	}
	now := time.Now()
	var wait time.Duration
	if !waitStart.IsZero() {
		wait = now.Sub(waitStart)
	}
	failure := ""
	if requestErr != nil {
		failure = "transport"
		if status != 0 {
			failure = "body"
		}
	}
	id := ""
	if raw := hdr.Get("x-ms-activity-id"); raw != "" {
		id = fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
	}
	retry, _ := strconv.ParseInt(hdr.Get("x-ms-retry-after-ms"), 10, 64)
	fingerprint := sha256.Sum256([]byte(req.URL.Path + "\x00" + req.Header.Get("x-ms-continuation") + "\x00" + req.Header.Get("x-ms-documentdb-partitionkeyrangeid") + "\x00" + string(body)))
	f, err := os.OpenFile(t.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(map[string]any{
		"call": t.call, "attempt": attempt + 1, "request": fmt.Sprintf("%x", fingerprint),
		"status": status, "activity": id, "synthetic": synthetic, "failure": failure,
		"retryAfterMs": retry, "observedNs": now.Add(-wait).UnixNano(), "waitNs": wait.Nanoseconds(),
	})
	return errors.Join(err, f.Close())
}
