package engine

import (
	"os"
	"time"
)

// adaptiveLinger selects the experimental flush linger (MIKYU_LINGER=adaptive):
// the flusher waits for more writers only while the staged batch is sparse
// against recent ones and writers are still arriving, instead of sleeping the
// full linger every time.
var adaptiveLinger = os.Getenv("MIKYU_LINGER") == "adaptive"

const (
	// lingerMinQuiet is the shortest silence that counts as writers having stopped.
	lingerMinQuiet = 20 * time.Microsecond
	// lingerMaxGap caps one arrival gap's weight, so an idle spell does not stretch the quiet window.
	lingerMaxGap = 5 * time.Millisecond
)

// lingerStats tracks the arrival cadence and batch sizes the adaptive linger reads; guarded by wal.mu.
type lingerStats struct {
	calls    int           // pushes staged since the last flush
	lastPush time.Time     // when the newest push was staged
	gap      time.Duration // EWMA of the gap between pushes
	batch    float64       // EWMA of pushes per flushed batch
}

// arrived records one staged push.
func (s *lingerStats) arrived(now time.Time) {
	if !s.lastPush.IsZero() {
		g := min(now.Sub(s.lastPush), lingerMaxGap)
		s.gap += (g - s.gap) / 8
	}
	s.lastPush = now
	s.calls++
}

// flushed folds the batch just handed to the writer into the batch-size average.
func (s *lingerStats) flushed() {
	s.batch += (float64(s.calls) - s.batch) / 8
	s.calls = 0
}

// sparse reports whether the staged batch holds fewer than half the pushes recent batches carried.
func (s *lingerStats) sparse() bool { return float64(s.calls) < s.batch/2 }

// quiet is how long without an arrival means the writers have stopped coming.
func (s *lingerStats) quiet() time.Duration { return max(2*s.gap, lingerMinQuiet) }

// lingerAdaptive waits at most limit for more writers. It returns at once when
// the batch is full or no sparser than recent ones (the previous commit already
// batched them), and otherwise as soon as an arrival fills it, the writers fall
// quiet, or limit runs out.
func (w *wal) lingerAdaptive(limit time.Duration, maxBytes int64) {
	deadline := time.Now().Add(limit)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		w.mu.Lock()
		full := w.pendingBytes >= maxBytes
		sparse := w.linger.sparse()
		until := w.linger.lastPush.Add(w.linger.quiet())
		w.mu.Unlock()

		now := time.Now()
		if full || !sparse || !now.Before(until) || !now.Before(deadline) {
			return
		}
		if deadline.Before(until) {
			until = deadline
		}
		next := until.Sub(now)
		if timer == nil {
			timer = time.NewTimer(next)
		} else {
			timer.Reset(next)
		}
		select {
		case <-w.wake:
		case <-timer.C:
		case <-w.shutdown:
			return
		}
	}
}
