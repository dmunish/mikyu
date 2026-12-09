package metrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHistogramViewCoversTheLastWindow: recent quantiles and max forget what the window left behind.
func TestHistogramViewCoversTheLastWindow(t *testing.T) {
	h := NewHistogram(DurationBounds)
	start, half := time.Unix(1_000, 0), HealthWindow/2
	for range 10 {
		h.Observe(2)
	}
	v := h.View(start)
	assert.EqualValues(t, 10, v.Recent.Count, "the first read covers everything so far")
	assert.InDelta(t, 2, v.Recent.Max, 1e-9)

	for range 5 {
		h.Observe(0.001)
	}
	v = h.View(start.Add(half))
	assert.EqualValues(t, 5, v.Recent.Count, "the slow calls fell out with the half they arrived in")
	assert.InDelta(t, 0.001, v.Recent.Max, 1e-9, "the max forgets with the counts")
	assert.LessOrEqual(t, v.Recent.P99, 0.001)

	v = h.View(start.Add(2 * half))
	assert.Zero(t, v.Recent, "an idle window reads empty")
	assert.EqualValues(t, 15, v.Total, "the cumulative buckets never forget")
	assert.InDelta(t, 2, v.Max, 1e-9)
}

// TestHistogramViewBetweenRotations: a read inside a half neither rotates nor drops observations.
func TestHistogramViewBetweenRotations(t *testing.T) {
	h := NewHistogram(DurationBounds)
	start := time.Unix(1_000, 0)
	h.Observe(1)
	h.View(start)
	h.Observe(3)
	v := h.View(start.Add(time.Second))
	assert.EqualValues(t, 2, v.Recent.Count)
	assert.InDelta(t, 3, v.Recent.Max, 1e-9)
}

// TestWindowRecentOfBucketsOnly: a cumulative histogram with no exact max is windowed by its buckets.
func TestWindowRecentOfBucketsOnly(t *testing.T) {
	var w Window
	start := time.Unix(1_000, 0)
	cumulative := HistogramSnapshot{Bounds: []float64{1, 2, 3}, Counts: []uint64{0, 0, 4, 0}}
	require.EqualValues(t, 4, w.Recent(start, cumulative).Total)

	cumulative.Counts = []uint64{6, 0, 4, 0}
	recent := w.Recent(start.Add(HealthWindow/2), cumulative)
	assert.EqualValues(t, 6, recent.Total)
	assert.InDelta(t, 1, recent.Percentile(1), 1e-9, "the old slow bucket no longer bounds the max")
}
