package bench

// HostStats is the bench process's own cumulative resource use; zero values mean the platform cannot read them.
type HostStats struct {
	CPUSeconds   float64
	PeakRSSBytes int64
}

// readHostStats reads the bench process's cumulative CPU time and peak resident set.
func readHostStats() HostStats { return readPlatform() }
