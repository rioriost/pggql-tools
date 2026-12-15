// SPDX-License-Identifier: MIT

package filelock

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLockExclusiveAndUnlock(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "test.lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer func() { _ = f.Close() }()

	if err := LockExclusive(f); err != nil {
		t.Fatalf("LockExclusive: %v", err)
	}
	if err := Unlock(f); err != nil {
		t.Fatalf("Unlock: %v", err)
	}
}
