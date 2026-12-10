package main

// usage is the tuner's own cumulative cost: CPU seconds split by mode, and the peak resident set.
type usage struct {
	UserS, SysS  float64
	PeakRSSBytes int64
}
