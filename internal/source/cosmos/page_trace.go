// SPDX-License-Identifier: MIT
package cosmos

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

// One call covers all attempts to read the same page. Only load processes in
// the live drill opt in. Never log URLs, tokens, query text or error messages.
type pageTrace struct {
	path    string
	call    uint64
	started time.Time
	peer    *atomic.Pointer[string]
}

var pageCalls atomic.Uint64

func newPageTrace(resource string) pageTrace {
	if resource == "docs" {
		if path := os.Getenv("PGGQL_COSMOS_RETRY_LOG"); path != "" {
			return pageTrace{path: path, call: pageCalls.Add(1)}
		}
	}
	return pageTrace{}
}

// Track the actual peer even when Go reuses a connection from the pool.
// Keep only a hash for comparison with the drill's regional DNS observations.
func (t *pageTrace) start(req *http.Request) *http.Request {
	if t.path == "" {
		return req
	}
	t.started = time.Now()
	peer := new(atomic.Pointer[string])
	t.peer = peer
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		if host, _, err := net.SplitHostPort(info.Conn.RemoteAddr().String()); err == nil {
			id := fmt.Sprintf("%x", sha256.Sum256([]byte(host)))
			peer.Store(&id)
		}
	}}
	return req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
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
	peer := ""
	if t.peer != nil {
		if p := t.peer.Load(); p != nil {
			peer = *p
		}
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
		"peer": peer, "startedNs": t.started.UnixNano(), "timeout": requestTimedOut(requestErr),
		"call": t.call, "attempt": attempt + 1, "request": fmt.Sprintf("%x", fingerprint),
		"status": status, "activity": id, "synthetic": synthetic, "failure": failure,
		"retryAfterMs": retry, "observedNs": now.Add(-wait).UnixNano(), "waitNs": wait.Nanoseconds(),
	})
	return errors.Join(err, f.Close())
}
