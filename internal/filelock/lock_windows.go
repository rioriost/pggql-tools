// SPDX-License-Identifier: MIT
//go:build windows

package filelock

import (
	"os"

	"golang.org/x/sys/windows"
)

// LockExclusive acquires an exclusive byte-range lock on f until Unlock is called.
func LockExclusive(f *os.File) error {
	var ol windows.Overlapped
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK, 0, 1, 0, &ol)
}

// Unlock releases a byte-range lock previously acquired on f.
func Unlock(f *os.File) error {
	var ol windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &ol)
}
