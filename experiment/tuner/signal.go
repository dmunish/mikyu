package main

import (
	"slices"
	"time"
)

// histogram is one cumulative bucket snapshot: per-bucket counts over upper bounds in seconds, the last bucket unbounded.
type histogram struct {
	bounds []float64
	counts []uint64
}

// delta returns the observations recorded between prev and cur, or false when the two do not share a layout.
func delta(prev, cur histogram) (histogram, bool) {
	if len(cur.counts) == 0 {
		return histogram{}, false
	}
	if len(prev.counts) == 0 {
		return histogram{bounds: cur.bounds, counts: slices.Clone(cur.counts)}, true
	}
	if len(prev.counts) != len(cur.counts) {
		return histogram{}, false
	}
	out := histogram{bounds: cur.bounds, counts: make([]uint64, len(cur.counts))}
	for i := range cur.counts {
		if cur.counts[i] < prev.counts[i] {
			return histogram{}, false
		}
		out.counts[i] = cur.counts[i] - prev.counts[i]
	}
	return out, true
}

// total returns the number of observations in h.
func (h histogram) total() uint64 {
	var n uint64
	for _, c := range h.counts {
		n += c
	}
	return n
}

// quantile interpolates the q-th quantile within its bucket, in seconds; 0 when h is empty.
func (h histogram) quantile(q float64) float64 {
	n := h.total()
	if n == 0 {
		return 0
	}
	rank := min(max(q, 0), 1) * float64(n)
	var seen uint64
	for i, c := range h.counts {
		prev := seen
		seen += c
		if float64(seen) < rank || c == 0 {
			continue
		}
		lower, upper := h.bucket(i)
		return lower + (rank-float64(prev))/float64(c)*(upper-lower)
	}
	lower, _ := h.bucket(len(h.counts) - 1)
	return lower
}

// bucket returns bucket i's bounds; the overflow bucket reports its lower bound as both edges.
func (h histogram) bucket(i int) (lower, upper float64) {
	if i > 0 && i-1 < len(h.bounds) {
		lower = h.bounds[i-1]
	}
	if i < len(h.bounds) {
		return lower, h.bounds[i]
	}
	return lower, lower
}

// median3 smooths the signal over the last three interval p99s, ignoring empty intervals.
type median3 struct {
	last []time.Duration
}

// push adds one interval's p99 and returns the median of the last three.
func (m *median3) push(v time.Duration) time.Duration {
	m.last = append(m.last, v)
	if len(m.last) > 3 {
		m.last = m.last[1:]
	}
	sorted := slices.Clone(m.last)
	slices.Sort(sorted)
	return sorted[len(sorted)/2]
}

// baselineMin is how many Hold intervals the baseline needs before it means anything.
const baselineMin = 5

// baseline is the median interval p99 over the last size intervals spent in Hold. It freezes while a policy adapts, so a degradation cannot become the new normal, and starts afresh afterwards, because the setting or the load has changed.
type baseline struct {
	size     int
	last     []time.Duration
	adapting bool
}

// follow records one interval under the state its decision reported; p99 is 0 when no append completed.
func (b *baseline) follow(state string, p99 time.Duration) {
	was := b.adapting
	if b.adapting = state == stateAdapt; b.adapting {
		return
	}
	if was {
		b.last = nil
	}
	if p99 > 0 {
		b.push(p99)
	}
}

// push records one Hold interval, dropping the oldest beyond size.
func (b *baseline) push(v time.Duration) {
	b.last = append(b.last, v)
	if len(b.last) > b.size {
		b.last = b.last[1:]
	}
}

// value returns the median, or 0 before baselineMin intervals.
func (b *baseline) value() time.Duration {
	if len(b.last) < baselineMin {
		return 0
	}
	return median(b.last)
}

// median returns the middle of v, averaging the two middles of an even count.
func median(v []time.Duration) time.Duration {
	n := len(v)
	sorted := slices.Sorted(slices.Values(v))
	return (sorted[(n-1)/2] + sorted[n/2]) / 2
}
