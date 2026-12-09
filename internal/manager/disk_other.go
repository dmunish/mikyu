//go:build !linux && !darwin && !freebsd && !windows

package manager

// diskSpace cannot read filesystem capacity on this platform and reports it unknown.
func diskSpace(string) (free, total int64) { return 0, 0 }
