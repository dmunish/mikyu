package bench

import (
	"math"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestHistogramAccuracy(t *testing.T) {
	const (
		samples = 1_000_000
		minNs   = 1_000.0
		maxNs   = 1e9
	)
	h := &Histogram{}
	rng := rand.New(rand.NewPCG(1, 2))
	for range samples {
		v := minNs * math.Pow(maxNs/minNs, rng.Float64())
		h.Record(time.Duration(v))
	}

	p50 := minNs * math.Sqrt(maxNs/minNs)
	p99 := minNs * math.Pow(maxNs/minNs, 0.99)
	assert.InDelta(t, p50, float64(h.Percentile(0.50)), 0.05*p50, "p50")
	assert.InDelta(t, p99, float64(h.Percentile(0.99)), 0.05*p99, "p99")
	assert.Equal(t, int64(samples), h.Len())
}

func TestCOCorrection(t *testing.T) {
	m := NewMeasure()
	past := time.Now().Add(-time.Second)
	for range 1000 {
		obs := m.Start(past)
		m.Finish(obs, 1)
	}
	view := m.Summary(time.Second, 1)
	assert.Greater(t, view.Latency.P99, view.Service.P99, "a scheduled backlog must inflate latency over service time")
	assert.Greater(t, view.Latency.P99, (990 * time.Millisecond).Nanoseconds(), "within one histogram bucket of the second it waited")
}

func TestConcurrentRecord(t *testing.T) {
	m := NewMeasure()
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			for i := range 1000 {
				m.Record(time.Duration(i+1)*time.Microsecond, 1)
			}
		})
	}
	wg.Wait()

	view := m.Summary(2*time.Second, 100)
	assert.Equal(t, int64(100_000), view.Messages)
	assert.InDelta(t, 50_000.0, view.ThroughputMsgs, 1e-9)
	assert.InDelta(t, 5_000_000.0, view.ThroughputBytes, 1e-6)
	assert.Positive(t, view.Latency.P50)
	assert.NotEmpty(t, view.TailSamplesNS)
}

func TestSummaryWithoutAWindowHasNoThroughput(t *testing.T) {
	m := NewMeasure()
	m.Record(time.Millisecond, 4)
	view := m.Summary(0, 100)
	assert.Equal(t, int64(4), view.Messages)
	assert.Zero(t, view.ThroughputMsgs)
}

func TestHistogramMerge(t *testing.T) {
	a, b := &Histogram{}, &Histogram{}
	for i := range 100 {
		a.Record(time.Duration(i+1) * time.Microsecond)
		b.Record(time.Duration(i+1) * time.Millisecond)
	}
	a.Merge(b)
	assert.Equal(t, int64(200), a.Len())
	assert.Greater(t, a.Max(), time.Millisecond)
}

func TestTickReportsOnlyTheInterval(t *testing.T) {
	m := NewMeasure()
	m.Record(10*time.Microsecond, 64)
	first := m.Tick()
	assert.Equal(t, int64(64), first.Messages)
	assert.Equal(t, int64(1), first.Samples, "one call covered the batch")
	assert.Positive(t, first.Latency.P99)

	second := m.Tick()
	assert.Zero(t, second.Messages)
	assert.Zero(t, second.Samples)
	assert.Zero(t, second.Latency.P99, "an idle interval has no latency, not the last one's")

	m.Record(20*time.Microsecond, 3)
	m.Record(30*time.Microsecond, 3)
	third := m.Tick()
	assert.Equal(t, int64(6), third.Messages)
	assert.Equal(t, int64(2), third.Samples)
	assert.Equal(t, int64(70), m.Messages())
}

func TestTrackTickAndView(t *testing.T) {
	var tr track
	tr.record(time.Millisecond)
	view, n := tr.tick()
	assert.Equal(t, int64(1), n)
	assert.Positive(t, view.P50)
	_, n = tr.tick()
	assert.Zero(t, n)
	tr.record(2 * time.Millisecond)
	assert.Greater(t, tr.view().Max, view.Max, "the cumulative view keeps every observation")
}

func TestTimerOverhead(t *testing.T) {
	overhead := TimerOverhead()
	assert.GreaterOrEqual(t, overhead, time.Nanosecond, "a clock read is never reported as free")
	assert.Less(t, overhead, time.Microsecond)
	assert.Equal(t, overhead, TimerOverhead(), "the calibration runs once")
}

func TestMeasureTimerOverheadSpansManyClockTicks(t *testing.T) {
	start := time.Now()
	overhead := measureTimerOverhead()
	assert.GreaterOrEqual(t, time.Since(start), timerMinSpan, "the span must dwarf a coarse clock tick")
	assert.GreaterOrEqual(t, overhead, time.Nanosecond)
}
