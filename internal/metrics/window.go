package metrics

import (
	"slices"
	"time"
)

// Window turns cumulative bucket counts into the counts of the last HealthWindow; callers serialize its use.
type Window struct {
	at   time.Time // start of the current half
	prev []uint64  // counts at the start of the previous half
	cur  []uint64  // counts at the start of the current half
}

// advance rotates the halves as time passes and returns the counts since the previous
// half began, so a reading covers between half the window and all of it. The first
// reading closes a half that began with the counts; rotated reports a new half.
func (w *Window) advance(now time.Time, counts []uint64) (recent []uint64, rotated bool) {
	switch {
	case w.prev == nil || len(w.prev) != len(counts):
		w.at, w.prev, w.cur = now, make([]uint64, len(counts)), slices.Clone(counts)
		rotated = true
	case now.Sub(w.at) >= HealthWindow/2:
		w.at, w.prev, w.cur = now, w.cur, slices.Clone(counts)
		rotated = true
	}
	recent = make([]uint64, len(counts))
	for i, n := range counts {
		if n > w.prev[i] {
			recent[i] = n - w.prev[i]
		}
	}
	return recent, rotated
}

// Recent returns the part of a cumulative histogram observed over the last window.
func (w *Window) Recent(now time.Time, cumulative HistogramSnapshot) HistogramSnapshot {
	counts, _ := w.advance(now, cumulative.Counts)
	return recentOf(cumulative.Bounds, counts, 0)
}

// recentOf assembles a window's snapshot; a zero max leaves the buckets to bound it.
func recentOf(bounds []float64, counts []uint64, max float64) HistogramSnapshot {
	s := HistogramSnapshot{Bounds: bounds, Counts: counts, Max: max}
	for _, n := range counts {
		s.Total += n
	}
	return s
}
