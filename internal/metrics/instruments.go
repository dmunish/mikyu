package metrics

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Counter is a monotonically increasing integer instrument.
type Counter struct{ v atomic.Int64 }

// Add increases the counter by n.
func (c *Counter) Add(n int64) {
	if c == nil {
		return
	}
	c.v.Add(n)
}

// Inc increases the counter by one.
func (c *Counter) Inc() { c.Add(1) }

// Load reads the current counter value.
func (c *Counter) Load() int64 {
	if c == nil {
		return 0
	}
	return c.v.Load()
}

// Gauge is an integer instrument that may move in either direction.
type Gauge struct{ v atomic.Int64 }

// Set stores n.
func (g *Gauge) Set(n int64) {
	if g == nil {
		return
	}
	g.v.Store(n)
}

// Add increases the gauge by n.
func (g *Gauge) Add(n int64) {
	if g == nil {
		return
	}
	g.v.Add(n)
}

// Load reads the current gauge value.
func (g *Gauge) Load() int64 {
	if g == nil {
		return 0
	}
	return g.v.Load()
}

// DurationBounds are every duration histogram's buckets, in seconds: 1-2-5 steps from 1 µs to 1 h.
var DurationBounds = durationBounds()

// durationBounds builds the 1-2-5 series; an hour bounds long polls and delayed tasks.
func durationBounds() []float64 {
	var b []float64
	for decade := 1e-6; decade < 1000; decade *= 10 {
		b = append(b, decade, 2*decade, 5*decade)
	}
	return append(b, 1000, 2000, 3600)
}

// HistogramSnapshot is an immutable point-in-time copy of a histogram.
type HistogramSnapshot struct {
	Bounds []float64 `json:"bounds"`
	Counts []uint64  `json:"counts"`
	Sum    float64   `json:"sum"`
	Total  uint64    `json:"total"`
	Max    float64   `json:"max"` // largest observation; 0 when only the buckets are known
}

// Percentile returns the approximate p-th quantile, interpolating within the rank bucket.
func (h HistogramSnapshot) Percentile(p float64) float64 {
	if h.Total == 0 || len(h.Counts) == 0 {
		return 0
	}
	p = min(max(p, 0), 1)
	rank := p * float64(h.Total)
	var cumulative uint64
	for i, count := range h.Counts {
		prev := cumulative
		cumulative += count
		if float64(cumulative) < rank {
			continue
		}
		lower, upper := h.interval(i)
		if h.Max > 0 && i < len(h.Counts) {
			upper = min(upper, h.Max)
			if i == len(h.Bounds) {
				upper = h.Max
			}
			lower = min(lower, upper)
		}
		if count == 0 || upper <= lower {
			return upper
		}
		frac := (rank - float64(prev)) / float64(count)
		return lower + frac*(upper-lower)
	}
	if h.Max > 0 {
		return h.Max
	}
	if len(h.Bounds) > 0 {
		return h.Bounds[len(h.Bounds)-1]
	}
	return 0
}

// interval returns the lower and upper bounds of bucket i.
func (h HistogramSnapshot) interval(i int) (lower, upper float64) {
	if i > 0 && i-1 < len(h.Bounds) {
		lower = h.Bounds[i-1]
	}
	upper = lower
	switch {
	case i < len(h.Bounds):
		upper = h.Bounds[i]
	case len(h.Bounds) > 0:
		upper = h.Bounds[len(h.Bounds)-1]
	}
	return lower, upper
}

// viewOf renders a cumulative snapshot and the window's part of it as the wire view.
func viewOf(cumulative, recent HistogramSnapshot) HistogramView {
	return HistogramView{
		Bounds: cumulative.Bounds,
		Counts: cumulative.Counts,
		Sum:    cumulative.Sum,
		Total:  cumulative.Total,
		Max:    cumulative.Max,
		Recent: recentView(recent),
	}
}

// recentView summarizes a window's snapshot as quantiles.
func recentView(s HistogramSnapshot) RecentView {
	if s.Total == 0 {
		return RecentView{}
	}
	return RecentView{
		Count: s.Total,
		P50:   s.Percentile(0.50),
		P90:   s.Percentile(0.90),
		P99:   s.Percentile(0.99),
		P999:  s.Percentile(0.999),
		Max:   s.Percentile(1),
	}
}

// Histogram records the distribution of float64 observations into fixed buckets.
type Histogram struct {
	bounds []float64
	counts []atomic.Uint64
	sum    atomic.Uint64
	total  atomic.Uint64
	max    atomic.Uint64 // float bits of the largest observation
	half   atomic.Uint64 // float bits of the largest observation in the window's current half

	mu      sync.Mutex // serializes window rotation
	window  Window
	prevMax float64 // largest observation in the window's previous half
}

// NewHistogram builds a histogram with the given upper bounds.
func NewHistogram(bounds []float64) *Histogram {
	b := slices.Clone(bounds)
	slices.Sort(b)
	return &Histogram{bounds: b, counts: make([]atomic.Uint64, len(b)+1)}
}

// Observe records one observation.
func (h *Histogram) Observe(v float64) {
	if h == nil || len(h.counts) == 0 {
		return
	}
	i, _ := slices.BinarySearch(h.bounds, v)
	h.counts[i].Add(1)
	h.total.Add(1)
	raiseMax(&h.max, v)
	raiseMax(&h.half, v)
	for {
		old := h.sum.Load()
		next := math.Float64bits(math.Float64frombits(old) + v)
		if h.sum.CompareAndSwap(old, next) {
			return
		}
	}
}

// raiseMax lifts the float stored as bits to v when v is larger.
func raiseMax(bits *atomic.Uint64, v float64) {
	for {
		cur := bits.Load()
		if v <= math.Float64frombits(cur) || bits.CompareAndSwap(cur, math.Float64bits(v)) {
			return
		}
	}
}

// Snapshot copies the histogram's current state.
func (h *Histogram) Snapshot() HistogramSnapshot {
	if h == nil || len(h.counts) == 0 {
		return HistogramSnapshot{}
	}
	s := HistogramSnapshot{
		Bounds: slices.Clone(h.bounds),
		Counts: make([]uint64, len(h.counts)),
		Sum:    math.Float64frombits(h.sum.Load()),
		Total:  h.total.Load(),
		Max:    math.Float64frombits(h.max.Load()),
	}
	for i := range h.counts {
		s.Counts[i] = h.counts[i].Load()
	}
	return s
}

// View reads the histogram as its wire view: cumulative buckets plus quantiles over the last window.
func (h *Histogram) View(now time.Time) HistogramView {
	if h == nil || len(h.counts) == 0 {
		return HistogramView{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.Snapshot()
	counts, rotated := h.window.advance(now, s.Counts)
	if rotated {
		h.prevMax = math.Float64frombits(h.half.Swap(0))
	}
	recentMax := max(h.prevMax, math.Float64frombits(h.half.Load()))
	return viewOf(s, recentOf(s.Bounds, counts, recentMax))
}
