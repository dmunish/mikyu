//go:build linux

package node

import (
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// rssUnitBytes converts getrusage's Maxrss unit (kilobytes on Linux) to bytes.
const rssUnitBytes int64 = 1024

// procTTL bounds how long the /proc-derived gauges are cached between scans.
const procTTL = 5 * time.Second

type procStats struct {
	threads int64
	fds     int64
}

// procCache throttles /proc reads to one scan per ttl.
var procCache struct {
	mu    sync.Mutex
	at    time.Time
	stats procStats
}

// readProcessRSS returns the current resident set size in bytes from /proc/self/statm.
func readProcessRSS() int64 {
	fd, err := unix.Open("/proc/self/statm", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return 0
	}
	var buf [128]byte
	n, err := unix.Read(fd, buf[:])
	_ = unix.Close(fd)
	if err != nil || n <= 0 {
		return 0
	}
	// Fields are "size resident shared ...": skip the first, parse the second.
	data := buf[:n]
	i := 0
	for i < len(data) && data[i] != ' ' {
		i++
	}
	i++
	var pages int64
	digits := 0
	for ; i < len(data) && data[i] >= '0' && data[i] <= '9'; i++ {
		pages = pages*10 + int64(data[i]-'0')
		digits++
	}
	if digits == 0 {
		return 0
	}
	return pages * int64(os.Getpagesize())
}

// readProcessThreads returns the number of OS threads in the process.
func readProcessThreads() int64 { return cachedProcStats().threads }

// readProcessFDs returns the number of open file descriptors.
func readProcessFDs() int64 { return cachedProcStats().fds }

// cachedProcStats returns the /proc gauges, rescanning at most every ttl.
func cachedProcStats() procStats {
	procCache.mu.Lock()
	if time.Since(procCache.at) < procTTL {
		stats := procCache.stats
		procCache.mu.Unlock()
		return stats
	}
	procCache.mu.Unlock()

	stats := scanProcStats()
	procCache.mu.Lock()
	procCache.stats = stats
	procCache.at = time.Now()
	procCache.mu.Unlock()
	return stats
}

// scanProcStats reads the thread count and FD count from /proc.
func scanProcStats() procStats {
	var stats procStats
	if data, err := os.ReadFile("/proc/self/status"); err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			value, ok := strings.CutPrefix(line, "Threads:")
			if !ok {
				continue
			}
			if v, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil && v >= 0 {
				stats.threads = v
			}
			break
		}
	}
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		stats.fds = int64(len(entries))
	}
	return stats
}
