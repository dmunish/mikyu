package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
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

func TestBaselineIsAMedianThatExpires(t *testing.T) {
	b := baseline{size: 5}
	for _, ms := range []int{10, 1, 12} {
		b.push(time.Duration(ms) * time.Millisecond)
	}
	b.push(11 * time.Millisecond)
	require.Zero(t, b.value(), "too few intervals to mean anything")
	b.push(90 * time.Millisecond)
	require.Equal(t, 11*time.Millisecond, b.value(), "one quiet and one loud interval do not move it")
	for range 3 {
		b.push(20 * time.Millisecond)
	}
	require.Equal(t, 20*time.Millisecond, b.value(), "old intervals leave the window")
}

// scriptPolicy reports one state per interval and keeps what it saw.
type scriptPolicy struct {
	states []string
	seen   []observation
}

func (*scriptPolicy) Name() string { return "script" }

func (p *scriptPolicy) Decide(obs observation) decision {
	p.seen = append(p.seen, obs)
	return decision{State: p.states[len(p.seen)-1]}
}

func TestLoopFreezesTheBaselineWhileAdapting(t *testing.T) {
	ctx := context.Background()
	client, err := mikyu.Open(t.TempDir(), mikyu.WithMetricsHistograms(true))
	require.NoError(t, err)
	defer client.Close()
	_, err = client.CreateLog(ctx, "bench-0")
	require.NoError(t, err)
	rec, err := newRecorder(filepath.Join(t.TempDir(), "tuner.csv"))
	require.NoError(t, err)
	defer rec.close()

	const row = "1.000,measure,1000.000,0,1000.000,100,1,%d\n"
	pattern, add := benchSeries(t, testHeader+fmt.Sprintf(row, 10_000_000))
	series, err := openSeries(ctx, pattern, time.Second)
	require.NoError(t, err)
	defer series.close()

	pol := &scriptPolicy{}
	l := &loop{client: client, queue: "bench-0", pol: pol, rec: rec, series: series, baseline: baseline{size: 30}, maxFailures: 3}
	for i := range 20 {
		state, p99 := "hold", 10_000_000
		if i >= 6 {
			state, p99 = stateAdapt, 50_000_000
		}
		pol.states = append(pol.states, state)
		if i > 0 {
			add(fmt.Sprintf(row, p99))
		}
		require.NoError(t, l.tick(ctx))
	}
	require.Zero(t, pol.seen[4].Baseline)
	require.Equal(t, 10*time.Millisecond, pol.seen[5].Baseline)
	last := pol.seen[19]
	require.Equal(t, 50*time.Millisecond, last.Signal)
	require.Equal(t, 10*time.Millisecond, last.Baseline, "fourteen bad intervals did not become the new normal")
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
	require.NoError(t, rec.write(row{WallNS: 1, MetricsNS: 2, P99NS: -1, Delivered: -1, BrokerP99NS: -1, SignalNS: -1, BaselineNS: -1, Fitness: -1, BestWaitNS: -1, BestBytes: -1, WaitNS: 3, Bytes: 4, UpdateNS: -1, State: "observe", Decision: "hold", UpdateError: `bad, "x"`}))
	require.NoError(t, rec.close())

	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)
	require.Equal(t, columns, records[0])
	require.Len(t, records[1], len(columns))
	require.Empty(t, records[1][3], "an interval with no appends has no p99")
	require.Equal(t, `bad, "x"`, records[1][17])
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
	pattern, add := benchSeries(t, testHeader+"1.000,measure,1000.000,0,1000.000,100,1,10000000\n")
	series, err := openSeries(ctx, pattern, time.Second)
	require.NoError(t, err)
	defer series.close()
	l := &loop{client: client, queue: name, pol: &stepPolicy{to: want}, rec: rec, series: series, baseline: baseline{size: 30}, maxFailures: 3}
	require.NoError(t, l.tick(ctx))
	for range 20 {
		_, err := q.Append(ctx, []byte("payload"))
		require.NoError(t, err)
	}
	add("2.000,measure,1000.000,600,440.000,55,1,33000000000\n")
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
	require.Equal(t, "apply:test", records[1][10])
	require.Equal(t, []string{"55", "33000000000", "0.4400"}, records[2][2:5], "the signal is the client's")
	broker, err := strconv.ParseInt(records[2][5], 10, 64)
	require.NoError(t, err)
	require.Positive(t, broker, "the broker's own p99 is recorded beside it")
}
