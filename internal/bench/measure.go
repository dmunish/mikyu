package bench

import (
	"cmp"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dmunish/mikyu/internal/bench/result"
)

// histogramBuckets is the resolution of the log-linear latency histogram.
const histogramBuckets = 10000

// tailCapacity bounds the retained tail samples.
const tailCapacity = 4096

// histogramRatio is the geometric step between adjacent bucket bounds.
var histogramRatio float64

// histogramBounds is the ascending edge of every histogram bucket; index i covers [bounds[i-1], bounds[i]).
var histogramBounds = func() []float64 {
	const minNs = 1.0
	const maxNs = float64(time.Hour)
	ratio := math.Pow(maxNs/minNs, 1.0/float64(histogramBuckets-1))
	histogramRatio = ratio
	bounds := make([]float64, histogramBuckets)
	v := minNs
	for i := range bounds {
		bounds[i] = v
		v *= ratio
	}
	return bounds
}()

// Histogram is a log-linear latency histogram; the zero value is ready to use and safe for concurrent calls.
type Histogram struct {
	once   sync.Once
	counts []atomic.Uint64
	sum    atomic.Uint64
	total  atomic.Uint64
}

// init allocates the bucket counters once, so the zero value works without a constructor.
func (h *Histogram) init() {
	h.once.Do(func() { h.counts = make([]atomic.Uint64, histogramBuckets+1) })
}

// Record adds one latency observation.
func (h *Histogram) Record(v time.Duration) {
	h.init()
	ns := float64(v.Nanoseconds())
	idx, _ := slices.BinarySearch(histogramBounds, ns)
	h.counts[idx].Add(1)
	h.sum.Add(uint64(v.Nanoseconds()))
	h.total.Add(1)
}

// Merge folds another histogram's observations into this one.
func (h *Histogram) Merge(other *Histogram) {
	if other == nil {
		return
	}
	h.init()
	other.init()
	for i := range h.counts {
		if n := other.counts[i].Load(); n > 0 {
			h.counts[i].Add(n)
		}
	}
	h.sum.Add(other.sum.Load())
	h.total.Add(other.total.Load())
}

// Percentile returns the latency at rank p, interpolated within its bucket.
func (h *Histogram) Percentile(p float64) time.Duration {
	h.init()
	counts := make([]uint64, len(h.counts))
	for i := range h.counts {
		counts[i] = h.counts[i].Load()
	}
	return percentileFromCounts(counts, h.total.Load(), p)
}

// Max returns the upper edge of the highest non-empty bucket.
func (h *Histogram) Max() time.Duration {
	h.init()
	counts := make([]uint64, len(h.counts))
	for i := range h.counts {
		counts[i] = h.counts[i].Load()
	}
	return maxLatency(counts)
}

// Len returns the number of observations recorded.
func (h *Histogram) Len() int64 { return int64(h.total.Load()) }

// view renders the histogram's summary percentiles.
func (h *Histogram) view() result.HistogramView {
	h.init()
	counts := make([]uint64, len(h.counts))
	var total uint64
	for i := range h.counts {
		counts[i] = h.counts[i].Load()
		total += counts[i]
	}
	return viewFromCounts(counts, total)
}

// deltaView returns the observations added since the previous call, and their count, and advances prev.
func (h *Histogram) deltaView(prev *[]uint64) (result.HistogramView, int64) {
	h.init()
	if *prev == nil {
		*prev = make([]uint64, len(h.counts))
	}
	delta := make([]uint64, len(h.counts))
	var total uint64
	for i := range h.counts {
		cur := h.counts[i].Load()
		delta[i] = cur - (*prev)[i]
		(*prev)[i] = cur
		total += delta[i]
	}
	return viewFromCounts(delta, total), int64(total)
}

// viewFromCounts renders percentiles and a maximum from bucket counts.
func viewFromCounts(counts []uint64, total uint64) result.HistogramView {
	return result.HistogramView{
		P50:  percentileFromCounts(counts, total, 0.50).Nanoseconds(),
		P90:  percentileFromCounts(counts, total, 0.90).Nanoseconds(),
		P95:  percentileFromCounts(counts, total, 0.95).Nanoseconds(),
		P99:  percentileFromCounts(counts, total, 0.99).Nanoseconds(),
		P999: percentileFromCounts(counts, total, 0.999).Nanoseconds(),
		Max:  maxLatency(counts).Nanoseconds(),
	}
}

// percentileFromCounts interpolates the rank-p latency within its bucket.
func percentileFromCounts(counts []uint64, total uint64, p float64) time.Duration {
	if total == 0 {
		return 0
	}
	p = min(max(p, 0), 1)
	rank := max(uint64(p*float64(total)), 1)
	var seen uint64
	for i, n := range counts {
		if n == 0 {
			continue
		}
		if seen+n >= rank {
			lo, hi := boundAt(i-1), boundAt(i)
			frac := float64(rank-seen) / float64(n)
			return time.Duration(lo + frac*(hi-lo))
		}
		seen += n
	}
	return time.Duration(boundAt(len(counts) - 1))
}

// maxLatency returns the upper edge of the highest non-empty bucket.
func maxLatency(counts []uint64) time.Duration {
	for i, count := range slices.Backward(counts) {
		if count > 0 {
			return time.Duration(boundAt(i))
		}
	}
	return 0
}

// boundAt returns a bucket edge, clamping below zero and extending the overflow bucket.
func boundAt(i int) float64 {
	switch {
	case i < 0:
		return 0
	case i >= len(histogramBounds):
		return histogramBounds[len(histogramBounds)-1] * histogramRatio
	default:
		return histogramBounds[i]
	}
}

// track is one latency distribution read both cumulatively and per observer tick.
type track struct {
	h    Histogram
	mu   sync.Mutex
	prev []uint64
}

// record adds one observation.
func (t *track) record(d time.Duration) { t.h.Record(d) }

// view summarizes every observation so far.
func (t *track) view() result.HistogramView { return t.h.view() }

// tick summarizes the observations since the previous tick and counts them.
func (t *track) tick() (result.HistogramView, int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.h.deltaView(&t.prev)
}

// Observation is the token returned by Start; it carries the scheduled and actual send times.
type Observation struct {
	scheduled time.Time
	started   time.Time
}

// Measure accumulates one side's traffic: latency from each call's scheduled start, service time from its actual start.
type Measure struct {
	latency  track
	service  track
	tail     tailSamples
	messages atomic.Int64

	mu           sync.Mutex
	prevMessages int64
}

// Tick is one observer interval of a Measure.
type Tick struct {
	Messages int64
	Samples  int64
	Latency  result.HistogramView
	Service  result.HistogramView
}

// NewMeasure returns an empty measure.
func NewMeasure() *Measure { return &Measure{} }

// Start records the intended send time and returns a token Finish completes.
func (m *Measure) Start(scheduled time.Time) Observation {
	return Observation{scheduled: scheduled, started: time.Now()}
}

// Finish records one scheduled call covering n messages.
func (m *Measure) Finish(obs Observation, n int64) {
	now := time.Now()
	latency := now.Sub(obs.scheduled)
	m.latency.record(latency)
	m.service.record(now.Sub(obs.started))
	m.tail.record(latency)
	m.messages.Add(n)
}

// Record records one unscheduled call covering n messages.
func (m *Measure) Record(d time.Duration, n int64) {
	m.latency.record(d)
	m.service.record(d)
	m.tail.record(d)
	m.messages.Add(n)
}

// Messages returns how many messages the recorded calls covered.
func (m *Measure) Messages() int64 { return m.messages.Load() }

// Summary renders the side's cumulative outcome over a measured window of span.
func (m *Measure) Summary(span time.Duration, msgSize int) *result.SideView {
	total := m.messages.Load()
	view := &result.SideView{
		Messages:      total,
		Latency:       m.latency.view(),
		Service:       m.service.view(),
		TailSamplesNS: m.tail.snapshot(total),
	}
	if secs := span.Seconds(); secs > 0 {
		view.ThroughputMsgs = float64(total) / secs
		view.ThroughputBytes = view.ThroughputMsgs * float64(msgSize)
	}
	return view
}

// Tick returns the calls and messages recorded since the previous Tick.
func (m *Measure) Tick() Tick {
	m.mu.Lock()
	total := m.messages.Load()
	delta := total - m.prevMessages
	m.prevMessages = total
	m.mu.Unlock()

	latency, samples := m.latency.tick()
	service, _ := m.service.tick()
	return Tick{Messages: delta, Samples: samples, Latency: latency, Service: service}
}

// tailSamples keeps the largest observations in a bounded min-heap.
type tailSamples struct {
	mu sync.Mutex
	h  tailHeap
}

// record keeps the newest observation if it belongs in the tail.
func (t *tailSamples) record(v time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.h.items) < tailCapacity {
		t.h.push(v)
		return
	}
	if v > t.h.min() {
		t.h.replaceMin(v)
	}
}

// snapshot returns up to the top 0.1% of observations, largest first.
func (t *tailSamples) snapshot(total int64) []int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.h.items) == 0 {
		return nil
	}
	k := min(max(int(total/1000), 1), len(t.h.items))
	vals := slices.Clone(t.h.items)
	slices.SortFunc(vals, func(a, b time.Duration) int { return cmp.Compare(b, a) })
	out := make([]int64, k)
	for i := range k {
		out[i] = vals[i].Nanoseconds()
	}
	return out
}

// tailHeap is a min-heap of durations kept small enough to hold the tail.
type tailHeap struct {
	items []time.Duration
}

// min returns the smallest retained duration; the caller must ensure the heap is non-empty.
func (h *tailHeap) min() time.Duration { return h.items[0] }

// push adds a duration and restores the heap property.
func (h *tailHeap) push(v time.Duration) {
	h.items = append(h.items, v)
	i := len(h.items) - 1
	for i > 0 {
		parent := (i - 1) / 2
		if h.items[parent] <= h.items[i] {
			break
		}
		h.items[parent], h.items[i] = h.items[i], h.items[parent]
		i = parent
	}
}

// replaceMin overwrites the smallest duration and restores the heap property.
func (h *tailHeap) replaceMin(v time.Duration) {
	h.items[0] = v
	h.siftDown(0)
}

// siftDown restores the heap property starting at i.
func (h *tailHeap) siftDown(i int) {
	n := len(h.items)
	for {
		smallest := i
		if l := 2*i + 1; l < n && h.items[l] < h.items[smallest] {
			smallest = l
		}
		if r := 2*i + 2; r < n && h.items[r] < h.items[smallest] {
			smallest = r
		}
		if smallest == i {
			return
		}
		h.items[i], h.items[smallest] = h.items[smallest], h.items[i]
		i = smallest
	}
}

// timerOverhead measures the per-call time.Now cost once, on first use, so the CLI never pays for it at startup.
var timerOverhead = sync.OnceValue(measureTimerOverhead)

// Timer calibration bounds: enough calls, over a span many coarse clock ticks long (Windows ticks every 15.6 ms).
const (
	timerMinSamples = 100_000
	timerMinSpan    = 100 * time.Millisecond
	timerChunk      = 10_000
)

// measureTimerOverhead times batches of time.Now calls from a clock-tick edge and rounds the mean up to whole nanoseconds.
func measureTimerOverhead() time.Duration {
	edge := time.Now()
	start := edge
	for start.Equal(edge) {
		start = time.Now()
	}
	var calls int64
	var span time.Duration
	for calls < timerMinSamples || span < timerMinSpan {
		for range timerChunk {
			_ = time.Now()
		}
		calls += timerChunk
		span = time.Since(start)
	}
	return max(time.Duration(math.Ceil(float64(span)/float64(calls))), time.Nanosecond)
}

// TimerOverhead returns the measured cost of one time.Now call, at least 1 ns.
func TimerOverhead() time.Duration { return timerOverhead() }
