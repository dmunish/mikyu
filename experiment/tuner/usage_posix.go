//go:build linux || darwin

package main

import (
	"runtime"
	"syscall"
)

// readUsage reads getrusage; Maxrss is KiB on Linux and bytes on Darwin.
func readUsage() usage {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return usage{}
	}
	unit := int64(1024)
	if runtime.GOOS == "darwin" {
		unit = 1
	}
	return usage{
		UserS:        float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6,
		SysS:         float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6,
		PeakRSSBytes: int64(ru.Maxrss) * unit,
	}
}
