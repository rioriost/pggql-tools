//go:build !simfault

// SPDX-License-Identifier: MIT
package simfault

import "io"

func Check() error               { return nil }
func Wrap(r io.Reader) io.Reader { return r }

func IsReaderOffline(error) bool { return false }
