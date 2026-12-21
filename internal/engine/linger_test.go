package engine

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// useFixedLinger runs the test under the fixed linger, whatever MIKYU_LINGER says.
func useFixedLinger(t *testing.T) {
	prev := adaptiveLinger
	adaptiveLinger = false
	t.Cleanup(func() { adaptiveLinger = prev })
}

// lingerWAL builds the parts of a wal the adaptive linger reads: recent
// batches of batch pushes, one push staged now, arrivals every gap.
func lingerWAL(batch float64, gap time.Duration) *wal {
	w := &wal{wake: make(chan struct{}, 1), shutdown: make(chan struct{})}
	w.linger = lingerStats{batch: batch, gap: gap, calls: 1, lastPush: time.Now()}
	w.pendingBytes = 1
	return w
}

func lingerFor(w *wal, limit time.Duration, maxBytes int64) time.Duration {
	start := time.Now()
	w.lingerAdaptive(limit, maxBytes)
	return time.Since(start)
}

func TestAdaptiveLingerSkipsWhenTheBatchIsNotSparse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := lingerWAL(2, 100*time.Microsecond) // one push against batches of two: not sparse
		require.Zero(t, lingerFor(w, 5*time.Millisecond, 1<<20))
	})
}

func TestAdaptiveLingerSkipsWhenTheBatchIsFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := lingerWAL(10, 100*time.Microsecond)
		w.pendingBytes = 1 << 20
		require.Zero(t, lingerFor(w, 5*time.Millisecond, 1<<20))
	})
}

func TestAdaptiveLingerEndsWhenWritersFallQuiet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := lingerWAL(10, 100*time.Microsecond) // sparse; quiet after 2 gaps
		require.Equal(t, 200*time.Microsecond, lingerFor(w, 5*time.Millisecond, 1<<20))
	})
}

func TestAdaptiveLingerNeverPassesTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := lingerWAL(10, 2*time.Millisecond) // quiet window 4 ms, limit 1 ms
		require.Equal(t, time.Millisecond, lingerFor(w, time.Millisecond, 1<<20))
	})
}

func TestAdaptiveLingerEndsWhenArrivalsFillTheBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := lingerWAL(4, 100*time.Microsecond)
		go func() {
			time.Sleep(50 * time.Microsecond)
			w.mu.Lock()
			w.linger.arrived(time.Now()) // two pushes against batches of four: no longer sparse
			w.mu.Unlock()
			w.wake <- struct{}{}
		}()
		require.Equal(t, 50*time.Microsecond, lingerFor(w, 5*time.Millisecond, 1<<20))
	})
}

func TestAdaptiveLingerKeepsWaitingWhileWritersArrive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := lingerWAL(20, 100*time.Microsecond)
		go func() {
			for range 3 { // each arrival inside the quiet window extends it, the batch stays sparse
				time.Sleep(150 * time.Microsecond)
				w.mu.Lock()
				w.linger.arrived(time.Now())
				w.mu.Unlock()
				select {
				case w.wake <- struct{}{}:
				default:
				}
			}
		}()
		// Arrivals at 150, 300, 450 µs pull the gap average toward 150 µs; the
		// linger ends one quiet window after the last of them.
		d := lingerFor(w, 5*time.Millisecond, 1<<20)
		require.Greater(t, d, 450*time.Microsecond)
		require.Less(t, d, 450*time.Microsecond+2*150*time.Microsecond+time.Microsecond)
	})
}

func TestAdaptiveLingerStopsOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := lingerWAL(10, time.Millisecond)
		go func() {
			time.Sleep(100 * time.Microsecond)
			close(w.shutdown)
		}()
		require.Equal(t, 100*time.Microsecond, lingerFor(w, 5*time.Millisecond, 1<<20))
	})
}

func TestLingerStatsAverageBatchesAndGaps(t *testing.T) {
	var s lingerStats
	now := time.Unix(0, 0)
	for range 4 {
		s.arrived(now)
		now = now.Add(time.Second) // an idle spell counts as lingerMaxGap, not a second
	}
	require.Equal(t, 4, s.calls)
	require.LessOrEqual(t, s.gap, lingerMaxGap)
	s.flushed()
	require.Zero(t, s.calls)
	require.InDelta(t, 0.5, s.batch, 1e-9)
	require.Equal(t, lingerMinQuiet, (&lingerStats{}).quiet())
}
