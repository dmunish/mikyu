//go:build !linux

package engine

import "os"

// startWriteback is a no-op where the platform has no range writeback hint.
func startWriteback(*os.File, int64, int64) error { return nil }
