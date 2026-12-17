//go:build simfault

// SPDX-License-Identifier: MIT
package simfault

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInterruptedRead(t *testing.T) {
	d := t.TempDir()
	t.Setenv("PRODSIM_F2_JOB", "the-job")
	t.Setenv("PRODSIM_ROUTE_DIR", d)
	input := Wrap(strings.NewReader("payload"))
	flag := filepath.Join(d, "F2.offline")
	if err := os.WriteFile(flag, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(input); err == nil {
		t.Fatal("read succeeded during outage")
	}
	if ack, err := os.ReadFile(filepath.Join(d, "F2.blocked")); err != nil || string(ack) != "the-job" {
		t.Fatalf("%q %v", ack, err)
	}
	if err := os.Remove(flag); err != nil {
		t.Fatal(err)
	}
	if payload, err := io.ReadAll(input); err != nil || string(payload) != "payload" {
		t.Fatalf("%q %v", payload, err)
	}
}
