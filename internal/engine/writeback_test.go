package engine

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dmunish/mikyu/internal/spec"
)

// An async segment starts the writeback of its completed prefix in
// writebackBytes steps, as contiguous ranges from the segment start, so its
// dirty pages stay bounded and the seal fsync never flushes the whole segment.
func TestAsyncWALStartsWritebackInSteps(t *testing.T) {
	type span struct{ off, n int64 }
	var mu sync.Mutex
	var spans []span
	writebackHook = func(off, n int64) {
		mu.Lock()
		spans = append(spans, span{off, n})
		mu.Unlock()
	}
	t.Cleanup(func() { writebackHook = nil })

	cfg := testConfig()
	cfg.Durability = spec.DurabilityAsync
	seg, err := openSegment(t.TempDir(), 0, 0)
	require.NoError(t, err)
	defer seg.Close()
	w := newWAL(seg, cfg, 0, nil)
	require.NotNil(t, w.wb)
	w.start()

	const recLen = 1 << 20
	const count = 3 * writebackBytes / recLen
	rec := make([]byte, recLen)
	for i := range count {
		entry := asyncEntry{seg: seg, rec: rec, pos: int64(i) * recLen, recLen: recLen, offset: uint64(i)}
		require.NoError(t, w.pushAsyncBatch(t.Context(), []asyncEntry{entry}))
	}
	waitWALDrained(t, w, count)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		var covered int64
		for _, s := range spans {
			covered += s.n
		}
		return covered >= 2*writebackBytes
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, w.stop())

	mu.Lock()
	defer mu.Unlock()
	var want int64
	for _, s := range spans {
		require.Equal(t, want, s.off, "writeback ranges must continue where the last one ended")
		require.GreaterOrEqual(t, s.n, int64(writebackBytes), "writeback starts only once a full step has accumulated")
		want += s.n
	}
	require.LessOrEqual(t, want, int64(count*recLen))
}

// Sync batches are fdatasync'd as they land, so a sync WAL runs no writeback.
func TestSyncWALRunsNoWriteback(t *testing.T) {
	seg, err := openSegment(t.TempDir(), 0, 0)
	require.NoError(t, err)
	defer seg.Close()
	w := newWAL(seg, testConfig(), 0, nil)
	require.Nil(t, w.wb)
	w.start()
	require.NoError(t, w.stop())
}

// Completions of batches submitted out of reservation order never move the
// written frontier backwards.
func TestWritebackFrontierIsMonotonic(t *testing.T) {
	seg, err := openSegment(t.TempDir(), 0, 0)
	require.NoError(t, err)
	defer seg.Close()
	b := newWriteback(seg.logFile)
	defer b.close()
	b.advance(10)
	b.advance(4)
	require.Equal(t, int64(10), b.end.Load())
}
