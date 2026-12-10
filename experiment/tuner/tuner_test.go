package main

import (
	"context"
	"encoding/csv"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dmunish/mikyu"
)

func TestDeltaSubtractsCumulativeBuckets(t *testing.T) {
	prev := histogram{bounds: []float64{1, 2, 5}, counts: []uint64{1, 2, 0, 0}}
	cur := histogram{bounds: []float64{1, 2, 5}, counts: []uint64{1, 5, 4, 0}}
	d, ok := delta(prev, cur)
	require.True(t, ok)
	require.Equal(t, []uint64{0, 3, 4, 0}, d.counts)
	require.EqualValues(t, 7, d.total())

	_, ok = delta(cur, prev)
	require.False(t, ok, "a counter that went backwards means a restarted daemon, not an interval")
	_, ok = delta(histogram{counts: []uint64{1}}, cur)
	require.False(t, ok)
}

func TestQuantileInterpolatesWithinBucket(t *testing.T) {
	h := histogram{bounds: []float64{1, 2, 4}, counts: []uint64{0, 10, 0, 0}}
	require.InDelta(t, 1.5, h.quantile(0.5), 1e-9)
	require.InDelta(t, 1.99, h.quantile(0.99), 1e-9)
	require.Zero(t, histogram{bounds: []float64{1}, counts: []uint64{0, 0}}.quantile(0.99))

	overflow := histogram{bounds: []float64{1, 2}, counts: []uint64{0, 0, 3}}
	require.Equal(t, 2.0, overflow.quantile(0.99), "the open top bucket reports its lower edge")
}

func TestMedian3SmoothsOneSpike(t *testing.T) {
	var m median3
	require.Equal(t, 5*time.Millisecond, m.push(5*time.Millisecond))
	m.push(5 * time.Millisecond)
	require.Equal(t, 5*time.Millisecond, m.push(90*time.Millisecond))
	require.Equal(t, 7*time.Millisecond, func() time.Duration { m.push(6 * time.Millisecond); return m.push(7 * time.Millisecond) }())
}

func TestFloorExpiresSoItCanRise(t *testing.T) {
	f := floor{window: 10 * time.Second}
	t0 := time.Unix(0, 0)
	require.Equal(t, 3*time.Millisecond, f.push(t0, 3*time.Millisecond))
	require.Equal(t, 3*time.Millisecond, f.push(t0.Add(4*time.Second), 9*time.Millisecond))
	require.Equal(t, 3*time.Millisecond, f.push(t0.Add(8*time.Second), 8*time.Millisecond))
	require.Equal(t, 8*time.Millisecond, f.push(t0.Add(12*time.Second), 10*time.Millisecond), "the 3 ms sample left the window")
	require.Equal(t, 2*time.Millisecond, f.push(t0.Add(13*time.Second), 2*time.Millisecond))
}

func TestSpaceRoundTripsAndClamps(t *testing.T) {
	sp := defaultSpace
	x, y := sp.normalize(setting{Wait: sp.MinWait, Bytes: sp.MaxBytes})
	require.Zero(t, x)
	require.Equal(t, 1.0, y)

	s := setting{Wait: 5 * time.Millisecond, Bytes: 256 << 10}
	x, y = sp.normalize(s)
	require.Equal(t, s, sp.denormalize(x, y))

	require.Equal(t, setting{Wait: sp.MaxWait, Bytes: sp.MinBytes}, sp.denormalize(7, -3))
}

func TestRecorderWritesHeaderAndAbsentCells(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tuner.csv")
	rec, err := newRecorder(path)
	require.NoError(t, err)
	require.NoError(t, rec.write(row{WallNS: 1, MetricsNS: 2, P99NS: -1, SignalNS: -1, FloorNS: -1, WaitNS: 3, Bytes: 4, UpdateNS: -1, State: "observe", Decision: "hold", UpdateError: `bad, "x"`}))
	require.NoError(t, rec.close())

	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)
	require.Equal(t, columns, records[0])
	require.Len(t, records[1], len(columns))
	require.Empty(t, records[1][3], "an interval with no appends has no p99")
	require.Equal(t, `bad, "x"`, records[1][12])
}

// stepPolicy applies one fixed setting on its first decision, then holds.
type stepPolicy struct {
	to   setting
	done bool
}

func (*stepPolicy) Name() string { return "step" }

func (p *stepPolicy) Decide(observation) decision {
	if p.done {
		return decision{State: "hold"}
	}
	p.done = true
	return decision{Apply: true, Next: p.to, State: "adapt", Reason: "test"}
}

func TestLoopRefusesWithoutHistograms(t *testing.T) {
	ctx := context.Background()
	client, err := mikyu.Open(t.TempDir())
	require.NoError(t, err)
	defer client.Close()
	_, err = client.CreateLog(ctx, "bench-0")
	require.NoError(t, err)
	rec, err := newRecorder(filepath.Join(t.TempDir(), "tuner.csv"))
	require.NoError(t, err)
	defer rec.close()
	l := &loop{client: client, queue: "bench-0", pol: nullPolicy{}, rec: rec, maxFailures: 3}
	require.ErrorIs(t, l.tick(ctx), errNoHistogram)
}

func TestLoopObservesAndApplies(t *testing.T) {
	ctx := context.Background()
	client, err := mikyu.Open(t.TempDir(), mikyu.WithMetricsHistograms(true))
	require.NoError(t, err)
	defer client.Close()
	q, err := client.CreateLog(ctx, "bench-0", mikyu.WithDurability(mikyu.DurabilitySync), mikyu.WithMaxFlushWait(10*time.Millisecond))
	require.NoError(t, err)

	path := filepath.Join(t.TempDir(), "tuner.csv")
	rec, err := newRecorder(path)
	require.NoError(t, err)
	name, err := discover(ctx, client, config{Prefix: "bench-", DiscoverTimeout: time.Second})
	require.NoError(t, err)
	require.Equal(t, "bench-0", name)

	want := setting{Wait: 2 * time.Millisecond, Bytes: 64 << 10}
	l := &loop{client: client, queue: name, pol: &stepPolicy{to: want}, rec: rec, floor: floor{window: time.Minute}, maxFailures: 3}
	require.NoError(t, l.tick(ctx))
	for range 20 {
		_, err := q.Append(ctx, []byte("payload"))
		require.NoError(t, err)
	}
	require.NoError(t, l.tick(ctx))
	require.NoError(t, rec.close())

	desc, err := client.DescribeQueue(ctx, name)
	require.NoError(t, err)
	require.Equal(t, want.Wait, desc.Effective.Flush.MaxWait.Duration())
	require.Equal(t, want.Bytes, *desc.Effective.Flush.MaxBytes)

	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)
	require.Len(t, records, 3)
	require.Equal(t, "apply:test", records[1][8])
	require.Equal(t, "20", records[2][2], "the second interval saw every append")
	require.NotEmpty(t, records[2][3])
}
