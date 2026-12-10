package bench

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dmunish/mikyu"
	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/metrics"
	"github.com/dmunish/mikyu/internal/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestObserverStop(t *testing.T) {
	client, err := mikyu.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	env, err := newEnvelope(t.TempDir(), result.Result{Version: result.CurrentVersion})
	require.NoError(t, err)

	r := newRunner(Options{Mode: ModeProduce, Workload: Workload{Kind: KindLog, Batch: 1}}, client, nil)
	obs := newObserver(r, env, io.Discard)
	obs.Start(t.Context())
	time.Sleep(1100 * time.Millisecond)
	obs.Stop()
	obs.Stop()
	require.NoError(t, env.series.Close())
}

// walQueue builds one queue's view with the engine counters the storage columns read.
func walQueue(name string, appends, flushes, blocks, hits, misses int64, commitCounts []uint64) metrics.QueueView {
	var total uint64
	for _, n := range commitCounts {
		total += n
	}
	return metrics.QueueView{
		Name: name,
		Counters: map[string]int64{
			"records_in": appends, "wal_commits": flushes, "wal_block_events": blocks,
			"cache_hits": hits, "cache_misses": misses,
		},
		Gauges: map[string]int64{"size_bytes": 1000, "wal_unflushed_bytes": 7, "last_offset": appends},
		Histograms: map[string]metrics.HistogramView{
			"wal_commit_duration": {Bounds: []float64{1e-3, 1e-2, 1e-1}, Counts: commitCounts, Total: total},
		},
		Spec: spec.Spec{Flush: spec.FlushSpec{MaxWait: new(spec.Duration(2 * time.Millisecond))}},
	}
}

func TestSampleStorageDiffsCountersAgainstThePreviousRow(t *testing.T) {
	names := []string{"q0", "q1"}
	at := time.Unix(1000, 0)
	before := mikyu.Metrics{Timestamp: at, Queues: []metrics.QueueView{
		walQueue("q0", 100, 10, 1, 5, 5, []uint64{10, 0, 0, 0}),
		walQueue("q1", 100, 10, 1, 5, 5, []uint64{10, 0, 0, 0}),
		walQueue("other", 1e6, 1e6, 1e6, 1e6, 1e6, []uint64{0, 0, 0, 1e6}),
	}}
	after := mikyu.Metrics{
		Timestamp: at.Add(2 * time.Second),
		Queues: []metrics.QueueView{
			walQueue("q0", 600, 20, 4, 35, 5, []uint64{10, 9, 1, 0}),
			walQueue("q1", 600, 20, 1, 5, 5, []uint64{10, 10, 0, 0}),
			walQueue("other", 2e6, 2e6, 2e6, 2e6, 2e6, []uint64{0, 0, 0, 2e6}),
		},
	}

	prev := totalsOf(before, names)
	row := result.NewRow(1, "measure")
	next := sampleStorage(&row, after, names, prev)

	get := func(c result.Column) float64 {
		t.Helper()
		v, ok := row.Get(c)
		require.True(t, ok, c.Spec().Key)
		return v
	}
	assert.Equal(t, 10.0, get(result.ColWALCommitRate), "20 commits over 2 s, other queues ignored")
	assert.Equal(t, 50.0, get(result.ColWALCommitRecords), "1000 records over 20 commits")
	assert.Equal(t, 1.5, get(result.ColWALBlockRate))
	assert.Equal(t, 1.0, get(result.ColCacheHitRatio), "30 hits and no misses this interval")
	assert.Equal(t, 2000.0, get(result.ColStoredBytes))
	assert.Equal(t, 14.0, get(result.ColWALUnflushed))
	assert.Equal(t, float64(2*time.Millisecond), get(result.ColCfgMaxFlushWait), "the stored override, not the default")
	assert.Equal(t, float64(*spec.Builtin().Flush.MaxBytes), get(result.ColCfgMaxFlushBytes))
	p99 := get(result.ColWALCommitP99)
	assert.Greater(t, p99, float64(time.Millisecond), "this interval's commits sat in the 1–10 ms and 10–100 ms buckets")
	assert.LessOrEqual(t, p99, float64(100*time.Millisecond))
	assert.Equal(t, int64(1200), next.appends, "the returned totals are the next row's baseline")
}

func TestSampleStorageLeavesRatesAbsentWithoutABaseline(t *testing.T) {
	snap := mikyu.Metrics{Timestamp: time.Unix(1000, 0), Queues: []metrics.QueueView{walQueue("q0", 10, 1, 0, 0, 0, []uint64{1, 0, 0, 0})}}
	row := result.NewRow(1, "measure")
	sampleStorage(&row, snap, []string{"q0"}, storageTotals{})
	for _, c := range []result.Column{result.ColWALCommitRate, result.ColWALCommitRecords, result.ColWALCommitP99, result.ColCacheHitRatio} {
		_, ok := row.Get(c)
		assert.False(t, ok, c.Spec().Key)
	}
	_, ok := row.Get(result.ColStoredBytes)
	assert.True(t, ok, "gauges need no baseline")
}

func TestSampleStorageWithoutReadsOrCommits(t *testing.T) {
	q := walQueue("q0", 10, 1, 0, 3, 3, []uint64{1, 0, 0, 0})
	prev := totalsOf(mikyu.Metrics{Timestamp: time.Unix(1000, 0), Queues: []metrics.QueueView{q}}, []string{"q0"})
	snap := mikyu.Metrics{Timestamp: time.Unix(1001, 0), Queues: []metrics.QueueView{q}}
	row := result.NewRow(1, "measure")
	sampleStorage(&row, snap, []string{"q0"}, prev)

	v, ok := row.Get(result.ColWALCommitRate)
	assert.True(t, ok)
	assert.Zero(t, v, "no commits is a reading of zero")
	_, ok = row.Get(result.ColWALCommitRecords)
	assert.False(t, ok, "records per commit is undefined without commits")
	_, ok = row.Get(result.ColCacheHitRatio)
	assert.False(t, ok, "a hit ratio is undefined without reads")
}

func TestCommitP99IgnoresHistogramsOff(t *testing.T) {
	_, ok := commitP99(metrics.HistogramSnapshot{}, metrics.HistogramSnapshot{})
	assert.False(t, ok)
}

func TestSampleClientFillsOnlyTheSidesTheModeDrives(t *testing.T) {
	r := newRunner(Options{Mode: ModeProduce, Workload: Workload{Kind: KindLog, Batch: 8, Rate: 800}}, nil, nil)
	r.producers.Record(time.Millisecond, 8)
	row := result.NewRow(1, "measure")
	r.sampleClient(&row, time.Now(), 0.5)

	v, ok := row.Get(result.ColProduceRate)
	require.True(t, ok)
	assert.Equal(t, 16.0, v)
	v, _ = row.Get(result.ColOfferedRate)
	assert.Equal(t, 800.0, v)
	_, ok = row.Get(result.ColSendBacklog)
	assert.True(t, ok)
	for _, c := range []result.Column{result.ColConsumeRate, result.ColConsumeP99, result.ColE2EP99} {
		_, ok := row.Get(c)
		assert.False(t, ok, "%s is not measured by a produce run", c.Spec().Key)
	}

	idle := result.NewRow(2, "measure")
	r.sampleClient(&idle, time.Now(), 1)
	_, ok = idle.Get(result.ColProduceP99)
	assert.False(t, ok, "a second with no calls has no latency")
	v, ok = idle.Get(result.ColProduceSamples)
	assert.True(t, ok)
	assert.Zero(t, v)
}

func TestSampleClientClosedLoopHasNoOfferedLoad(t *testing.T) {
	r := newRunner(Options{Mode: ModeMix, Workload: Workload{Kind: KindLog, Batch: 1}}, nil, nil)
	row := result.NewRow(1, "measure")
	r.sampleClient(&row, time.Now(), 1)
	_, ok := row.Get(result.ColOfferedRate)
	assert.False(t, ok)
	_, ok = row.Get(result.ColConsumeSamples)
	assert.True(t, ok, "a mix run measures its consumers")
}

// seriesOf reads a finished run's series and indexes a column's present readings by phase.
func seriesOf(t *testing.T, dir string, c result.Column) []float64 {
	t.Helper()
	rows, err := result.ReadSeries(dir)
	require.NoError(t, err)
	var out []float64
	for _, row := range rows {
		if v, ok := row.Get(c); ok && row.Phase == string(PhaseMeasure) {
			out = append(out, v)
		}
	}
	return out
}

// TestScheduledRunRecordsItsTimeline runs a schedule end to end: the rate and a queue parameter change mid-run,
// the series shows both, and result.json records when each change happened.
func TestScheduledRunRecordsItsTimeline(t *testing.T) {
	opts := baseOptions(t, ModeProduce)
	opts.Spec = asyncSpec()
	opts.Workload.Duration = 3500 * time.Millisecond
	opts.Workload.Rate = 2000
	opts.Workload.Schedule = []Step{
		{At: 1500 * time.Millisecond, Key: "rate", Value: "500"},
		{At: 1500 * time.Millisecond, Key: "max_flush_wait", Value: "3ms"},
		{At: time.Hour, Key: "rate", Value: "1"},
	}

	res, err := Run(t.Context(), opts)
	require.NoError(t, err)
	require.True(t, res.Complete)

	require.Len(t, res.Events, 2, "the step after the window never ran")
	assert.Equal(t, "rate", res.Events[0].Key)
	assert.Equal(t, "max_flush_wait", res.Events[1].Key)
	assert.Empty(t, res.Events[1].Error)
	assert.Positive(t, res.Events[1].TookNS, "a queue update is timed")
	assert.Greater(t, res.Events[0].T, 1.4, "events sit on the series clock")
	assert.Contains(t, res.Notes, "1 schedule steps fell after the measured window and were not applied")
	require.Len(t, res.Workload.Schedule, 3)

	offered := seriesOf(t, opts.Out, result.ColOfferedRate)
	require.NotEmpty(t, offered)
	assert.Equal(t, 2000.0, offered[0])
	assert.Equal(t, 500.0, offered[len(offered)-1])

	waits := seriesOf(t, opts.Out, result.ColCfgMaxFlushWait)
	require.NotEmpty(t, waits)
	assert.Equal(t, float64(3*time.Millisecond), waits[len(waits)-1], "the series shows the parameter the engine now reports")
	assert.NotEqual(t, waits[0], waits[len(waits)-1])

	assert.NotEmpty(t, seriesOf(t, opts.Out, result.ColProduceP99))
	assert.Empty(t, seriesOf(t, opts.Out, result.ColConsumeRate), "a produce run has no consume readings")
	assert.Empty(t, seriesOf(t, opts.Out, result.ColQueueBacklog), "nobody consumes, so nothing is behind")
}

func TestMixRunSeriesCarriesBothSides(t *testing.T) {
	opts := baseOptions(t, ModeMix)
	opts.Spec = asyncSpec()
	opts.Workload.Duration = 2500 * time.Millisecond
	opts.Workload.Workers = 2

	res, err := Run(t.Context(), opts)
	require.NoError(t, err)
	require.True(t, res.Complete)
	for _, c := range []result.Column{
		result.ColProduceRate, result.ColConsumeRate, result.ColE2EP99, result.ColQueueBacklog,
		result.ColWALCommitRate, result.ColBrokerCPU, result.ColBrokerMem, result.ColCfgMaxCache,
	} {
		assert.NotEmpty(t, seriesOf(t, opts.Out, c), c.Spec().Key)
	}
	assert.Empty(t, seriesOf(t, opts.Out, result.ColClientCPU), "under embedded access the bench is the broker")

	require.NotNil(t, res.Metrics.Resources)
	broker := res.Metrics.Resources.Broker
	assert.Positive(t, broker.CPUCoresMean)
	assert.Positive(t, broker.CPUCoresPeak, "the peak is the largest measure-phase row")
	assert.Positive(t, broker.CPUNSPerMsg)
	assert.Positive(t, broker.MemPeakBytes)
	assert.Nil(t, res.Metrics.Resources.Client)
	assert.Contains(t, res.Notes, "broker resources include the load generator; use --access daemon to separate them")
	assert.Empty(t, seriesOf(t, opts.Out, result.ColOfferedRate), "a closed-loop run offers no rate")
}

func TestSampleStorageRatesOnTheSnapshotClock(t *testing.T) {
	q := func(commits int64) metrics.QueueView {
		return walQueue("q0", commits, commits, 0, 0, 0, []uint64{1, 0, 0, 0})
	}
	prev := totalsOf(mikyu.Metrics{Timestamp: time.Unix(1000, 0), Queues: []metrics.QueueView{q(100)}}, []string{"q0"})
	row := result.NewRow(1, "measure")
	sampleStorage(&row, mikyu.Metrics{Timestamp: time.Unix(1004, 0), Queues: []metrics.QueueView{q(500)}}, []string{"q0"}, prev)
	v, ok := row.Get(result.ColWALCommitRate)
	require.True(t, ok)
	assert.Equal(t, 100.0, v, "400 commits over the broker's 4 s")

	stale := result.NewRow(2, "measure")
	sampleStorage(&stale, mikyu.Metrics{Queues: []metrics.QueueView{q(600)}}, []string{"q0"}, prev)
	_, ok = stale.Get(result.ColWALCommitRate)
	assert.False(t, ok, "a snapshot without a timestamp has no interval")
}

// slowMetrics is a client whose snapshots count 100 WAL commits per broker second and whose chosen calls answer late.
type slowMetrics struct {
	mikyu.Client
	origin time.Time
	calls  int
	delay  map[int]time.Duration
	fail   map[int]bool
}

// Metrics reads the counters at the call's start, then takes the call's delay to answer, as a busy broker does.
func (c *slowMetrics) Metrics(context.Context) (mikyu.Metrics, error) {
	now := time.Now()
	commits := int64(now.Sub(c.origin) / time.Second * 100)
	delay, fail := c.delay[c.calls], c.fail[c.calls]
	c.calls++
	time.Sleep(delay)
	if fail {
		return mikyu.Metrics{}, errors.New("broker unreachable")
	}
	return mikyu.Metrics{Timestamp: now, Queues: []metrics.QueueView{walQueue("q0", commits, commits, 0, 0, 0, []uint64{1, 0, 0, 0})}}, nil
}

// observeSlowCalls runs the observer for 6.5 s over a producer that makes 50 calls, with the 3 s sample answering 1.2 s late.
func observeSlowCalls(t *testing.T) []result.SeriesRow {
	return observeCalls(t, &slowMetrics{origin: time.Now(), delay: map[int]time.Duration{3: 1200 * time.Millisecond}})
}

// observeCalls runs the observer for 6.5 s over client and a producer that makes 50 calls.
func observeCalls(t *testing.T, client *slowMetrics) []result.SeriesRow {
	dir := t.TempDir()
	env, err := newEnvelope(dir, result.Result{Version: result.CurrentVersion})
	require.NoError(t, err)
	r := newRunner(Options{Mode: ModeProduce, Workload: Workload{Kind: KindLog, Batch: 1}}, client, []string{"q0"})
	r.current = PhaseMeasure
	obs := newObserver(r, env, io.Discard)
	obs.Start(t.Context())
	for range 50 {
		time.Sleep(100 * time.Millisecond)
		r.producers.Record(time.Millisecond, 1)
	}
	time.Sleep(1500 * time.Millisecond)
	obs.Stop()
	require.NoError(t, env.series.Close())
	rows, err := result.ReadSeries(dir)
	require.NoError(t, err)
	return rows
}

func TestObserverRatesBrokerCountersOnTheSnapshotClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rows := observeSlowCalls(t)
		require.NotEmpty(t, rows)
		for _, row := range rows {
			v, ok := row.Get(result.ColWALCommitRate)
			require.True(t, ok, "row at %.3f", row.T)
			assert.Equal(t, 100.0, v, "row at %.3f: the broker's rate, whatever the call took", row.T)
		}
	})
}

func TestObserverSkipsCatchUpTicksWithoutLosingCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rows := observeSlowCalls(t)
		require.NotEmpty(t, rows)
		var samples float64
		last := 0.0
		for _, row := range rows {
			assert.GreaterOrEqual(t, row.T-last, 0.5, "row at %.3f follows the previous one by a sliver", row.T)
			last = row.T
			v, ok := row.Get(result.ColProduceSamples)
			require.True(t, ok)
			samples += v
		}
		assert.Equal(t, 50.0, samples, "every call lands in exactly one row")
	})
}

func TestObserverSamplesOnWholeSeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rows := observeSlowCalls(t)
		var at []float64
		for _, row := range rows {
			at = append(at, row.T)
		}
		// The 3 s sample's call answers at 4.2 s, so the 4 s point is skipped and its interval folds into 5 s.
		assert.Equal(t, []float64{1, 2, 3, 5, 6}, at)
	})
}

func TestObserverKeepsTheBenchSideWhenMetricsFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rows := observeCalls(t, &slowMetrics{origin: time.Now(), fail: map[int]bool{2: true}})
		var samples float64
		for _, row := range rows {
			v, ok := row.Get(result.ColProduceSamples)
			require.True(t, ok, "row at %.3f", row.T)
			samples += v
			if row.T == 2 {
				_, ok := row.Get(result.ColWALCommitRate)
				assert.False(t, ok, "a failed call leaves the broker columns absent")
			}
		}
		assert.Equal(t, 50.0, samples, "a failed call still writes the bench's own readings")
	})
}

func TestNextSample(t *testing.T) {
	origin := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(s float64) time.Time { return origin.Add(time.Duration(s * float64(time.Second))) }
	cases := []struct {
		name            string
		last, now, want float64
	}{
		{"next whole second", 1, 1.0004, 2},
		{"a slow call skips the missed second", 3, 4.2, 5},
		{"a baseline just before a second waits for the one after", 0.7, 0.7, 2},
		{"exactly on a second moves to the next", 2, 2, 3},
	}
	for _, c := range cases {
		assert.Equal(t, at(c.want), nextSample(origin, at(c.last), at(c.now)), c.name)
	}
}
