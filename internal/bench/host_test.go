package bench

import (
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestReadHostStats(t *testing.T) {
	before := readHostStats()
	for deadline := time.Now().Add(50 * time.Millisecond); time.Now().Before(deadline); {
		runtime.Gosched()
	}
	after := readHostStats()

	switch runtime.GOOS {
	case "linux", "darwin", "windows":
		assert.Positive(t, after.PeakRSSBytes, "peak RSS must be readable on %s", runtime.GOOS)
		assert.Greater(t, after.CPUSeconds, before.CPUSeconds, "CPU time is cumulative and a busy loop advances it")
	default:
		assert.Zero(t, after)
	}
}
