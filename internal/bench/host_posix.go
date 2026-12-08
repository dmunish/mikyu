//go:build linux || darwin

package bench

import "syscall"

// readPlatform reads cumulative CPU time and peak RSS from getrusage.
func readPlatform() HostStats {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return HostStats{}
	}
	return HostStats{
		CPUSeconds:   timevalSeconds(ru.Utime) + timevalSeconds(ru.Stime),
		PeakRSSBytes: int64(ru.Maxrss) * rusageRSSUnit,
	}
}

// timevalSeconds converts a timeval to seconds.
func timevalSeconds(tv syscall.Timeval) float64 {
	return float64(tv.Sec) + float64(tv.Usec)/1e6
}
