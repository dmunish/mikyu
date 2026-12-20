package main

import (
	"errors"
	"path/filepath"
	"slices"

	"github.com/dmunish/mikyu/internal/bench/result"
)

// readCapacity is the median closed-loop throughput of a campaign's completed 0a runs, the C later loads are fractions of.
func readCapacity(dir string) (float64, error) {
	m, err := readManifest(dir)
	if err != nil {
		return 0, err
	}
	var reps []float64
	for _, r := range m.Runs {
		runDir := filepath.Join(dir, r.ID)
		if r.Stage != "0a" || !complete(runDir) {
			continue
		}
		benchDir, _ := benchRun(runDir)
		res, err := result.ReadResult(benchDir)
		if err != nil {
			return 0, err
		}
		if res.Metrics != nil && res.Metrics.Producers != nil && res.Metrics.Producers.ThroughputMsgs > 0 {
			reps = append(reps, res.Metrics.Producers.ThroughputMsgs)
		}
	}
	if len(reps) == 0 {
		return 0, errors.New("no completed 0a runs to take the capacity from")
	}
	slices.Sort(reps)
	mid := len(reps) / 2
	if len(reps)%2 == 1 {
		return reps[mid], nil
	}
	return (reps[mid-1] + reps[mid]) / 2, nil
}
