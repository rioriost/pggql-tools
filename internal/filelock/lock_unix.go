// SPDX-License-Identifier: MIT
//go:build !windows

package filelock

import (
	"os"

	"golang.org/x/sys/unix"
)

// LockExclusive acquires an exclusive advisory lock on f until Unlock is called.
func LockExclusive(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_EX)
}

// Unlock releases an advisory lock previously acquired on f.
func Unlock(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_UN)
}
