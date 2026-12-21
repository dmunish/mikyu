package bench

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/dmunish/mikyu"
	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/metrics"
)

// observer samples the run, its queues, and both processes once per second and streams one row per sample.
type observer struct {
	r      *runner
	env    *envelope
	stderr io.Writer

	lastAt    time.Time
	prev      storageTotals
	prevUsage usage
	calls     Histogram

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
}

// newObserver builds an observer over one run.
func newObserver(r *runner, env *envelope, stderr io.Writer) *observer {
	return &observer{r: r, env: env, stderr: stderr}
}

// Start takes the baseline the first row's per-second readings diff against, then samples every second; Stop ends it.
func (o *observer) Start(ctx context.Context) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ctx, o.cancel = context.WithCancel(ctx)
	o.done = make(chan struct{})
	o.lastAt = time.Now()
	if snapshot, err := o.r.client.Metrics(o.ctx); err == nil {
		o.prev = totalsOf(snapshot, o.r.queueNames)
		o.prevUsage = readUsage(snapshot, o.r.separateClient())
	}
	go o.run()
}

// Stop ends the sampling goroutine and records how long its client calls took.
func (o *observer) Stop() {
	o.mu.Lock()
	cancel, done := o.cancel, o.done
	o.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
	if o.calls.Len() > 0 {
		o.env.AddNote(fmt.Sprintf("observer metrics call p99: %s", o.calls.Percentile(0.99)))
	}
}

// sampleEvery is the observer's cadence: one row per second.
const sampleEvery = time.Second

// run samples on whole seconds of the series clock until the context ends.
func (o *observer) run() {
	defer close(o.done)
	timer := time.NewTimer(0)
	<-timer.C
	defer timer.Stop()
	for {
		timer.Reset(time.Until(nextSample(o.r.origin, o.lastAt, time.Now())))
		select {
		case <-o.ctx.Done():
			return
		case <-timer.C:
			o.tick()
		}
	}
}

// nextSample is the first whole second of the series clock after now that lies at least half a second past the last row.
func nextSample(origin, last, now time.Time) time.Time {
	next := origin.Add((now.Sub(origin)/sampleEvery + 1) * sampleEvery)
	if next.Sub(last) < sampleEvery/2 {
		next = next.Add(sampleEvery)
	}
	return next
}

// tick appends one row: the bench's own readings at the grid instant first, then the broker's from one Metrics call.
func (o *observer) tick() {
	now := time.Now()
	elapsed := now.Sub(o.lastAt).Seconds()
	o.lastAt = now
	row := result.NewRow(o.r.clock(now), string(o.r.phaseOf()))
	o.r.sampleClient(&row, now, elapsed)

	began := time.Now()
	snapshot, err := o.r.client.Metrics(o.ctx)
	o.calls.Record(time.Since(began))
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		fmt.Fprintf(o.stderr, "bench observer: metrics: %v\n", err)
		o.append(row)
		return
	}
	o.prev = sampleStorage(&row, snapshot, o.r.queueNames, o.prev)
	o.r.sampleBacklog(&row, snapshot)
	cur := readUsage(snapshot, o.r.separateClient())
	sampleResources(&row, o.prevUsage, cur)
	o.prevUsage = cur
	o.append(row)
}

// append folds a measure-phase row into the run's resource peaks and writes it to the series.
func (o *observer) append(row result.SeriesRow) {
	if row.Phase == string(PhaseMeasure) {
		o.r.resources.observe(row)
	}
	if err := o.env.AppendRow(row); err != nil {
		fmt.Fprintf(o.stderr, "bench observer: series: %v\n", err)
	}
}

// sampleClient fills the columns the bench itself measures: offered load and each side's traffic.
func (r *runner) sampleClient(row *result.SeriesRow, now time.Time, elapsed float64) {
	if r.pacer != nil {
		row.Set(result.ColOfferedRate, float64(r.pacer.offered()))
		row.Set(result.ColSendBacklog, float64(r.pacer.backlog(now)))
	}
	if r.drivesProduce() {
		t := r.producers.Tick()
		setSide(row, t, elapsed, result.ColProduceRate, result.ColProduceSamples)
		if t.Samples > 0 {
			row.Set(result.ColProduceP50, float64(t.Latency.P50))
			row.Set(result.ColProduceP99, float64(t.Latency.P99))
			row.Set(result.ColProduceMax, float64(t.Latency.Max))
			row.Set(result.ColProduceServiceP99, float64(t.Service.P99))
		}
	}
	if r.drivesConsume() {
		t := r.consumers.Tick()
		setSide(row, t, elapsed, result.ColConsumeRate, result.ColConsumeSamples)
		if t.Samples > 0 {
			row.Set(result.ColConsumeP50, float64(t.Latency.P50))
			row.Set(result.ColConsumeP99, float64(t.Latency.P99))
		}
	}
	if r.tracksDelivery() {
		if view, n := r.e2e.tick(); n > 0 {
			row.Set(result.ColE2EP50, float64(view.P50))
			row.Set(result.ColE2EP99, float64(view.P99))
		}
	}
}

// setSide writes a side's message rate and sample count.
func setSide(row *result.SeriesRow, t Tick, elapsed float64, rate, samples result.Column) {
	if elapsed > 0 {
		row.Set(rate, float64(t.Messages)/elapsed)
	}
	row.Set(samples, float64(t.Samples))
}

// sampleBacklog fills the queue backlog: what consumers have yet to take, only in a run that consumes.
func (r *runner) sampleBacklog(row *result.SeriesRow, snapshot mikyu.Metrics) {
	if !r.drivesConsume() {
		return
	}
	queues := runQueues(snapshot, r.queueNames)
	if !r.isLog() {
		var active int64
		for _, q := range queues {
			active += q.Tasks().Active
		}
		row.Set(result.ColQueueBacklog, float64(active))
		return
	}
	position, ok := r.consumerPosition()
	if !ok {
		return
	}
	var head int64
	for _, q := range queues {
		head += q.LastOffset()
	}
	row.Set(result.ColQueueBacklog, float64(max(head-int64(position), 0)))
}

// storageTotals are the cumulative engine counters a row diffs against.
type storageTotals struct {
	valid   bool
	at      time.Time // the broker's snapshot time, so rates never mix in the bench's clock
	appends int64
	commits int64
	blocks  int64
	hits    int64
	misses  int64
	commit  metrics.HistogramSnapshot // merged wal_flush_duration, in seconds
}

// totalsOf sums the run's queues' cumulative counters.
func totalsOf(snapshot mikyu.Metrics, names []string) storageTotals {
	t := storageTotals{valid: true, at: snapshot.Timestamp}
	for _, q := range runQueues(snapshot, names) {
		t.appends += q.Counters["records_in"]
		t.commits += q.Counters["wal_commits"]
		t.blocks += q.Counters["wal_block_events"]
		t.hits += q.Counters["cache_hits"]
		t.misses += q.Counters["cache_misses"]
		if h, ok := q.Histograms["wal_commit_duration"]; ok && len(h.Counts) > 0 {
			t.commit = mergeCounts(t.commit, h)
		}
	}
	return t
}

// mergeCounts adds one queue's histogram into the running total; every queue shares the engine's bounds.
func mergeCounts(acc metrics.HistogramSnapshot, h metrics.HistogramView) metrics.HistogramSnapshot {
	if acc.Counts == nil {
		return metrics.HistogramSnapshot{Bounds: h.Bounds, Counts: slices.Clone(h.Counts), Total: h.Total}
	}
	if len(acc.Counts) != len(h.Counts) {
		return acc
	}
	for i, n := range h.Counts {
		acc.Counts[i] += n
	}
	acc.Total += h.Total
	return acc
}

// sampleStorage fills the engine columns from one snapshot, rating counters over the broker's snapshot interval, and returns the next row's baseline.
func sampleStorage(row *result.SeriesRow, snapshot mikyu.Metrics, names []string, prev storageTotals) storageTotals {
	queues := runQueues(snapshot, names)
	var stored, pending int64
	for _, q := range queues {
		stored += q.SizeBytes()
		pending += q.Gauges["wal_unflushed_bytes"]
	}
	if len(queues) > 0 {
		row.Set(result.ColStoredBytes, float64(stored))
		row.Set(result.ColWALUnflushed, float64(pending))
		eff := queues[0].EffectiveSpec(snapshot.Session)
		if v := eff.Flush.MaxWait; v != nil {
			row.Set(result.ColCfgMaxFlushWait, float64(v.Duration()))
		}
		if v := eff.Flush.MaxBytes; v != nil {
			row.Set(result.ColCfgMaxFlushBytes, float64(*v))
		}
		if v := eff.Storage.MaxCache; v != nil {
			row.Set(result.ColCfgMaxCache, float64(*v))
		}
	}
	cur := totalsOf(snapshot, names)
	elapsed := cur.at.Sub(prev.at).Seconds()
	if !prev.valid || prev.at.IsZero() || elapsed <= 0 {
		return cur
	}
	commits := cur.commits - prev.commits
	row.Set(result.ColWALCommitRate, float64(commits)/elapsed)
	row.Set(result.ColWALBlockRate, float64(cur.blocks-prev.blocks)/elapsed)
	if commits > 0 {
		row.Set(result.ColWALCommitRecords, float64(cur.appends-prev.appends)/float64(commits))
		if p99, ok := commitP99(prev.commit, cur.commit); ok {
			row.Set(result.ColWALCommitP99, p99)
		}
	}
	if reads := (cur.hits - prev.hits) + (cur.misses - prev.misses); reads > 0 {
		row.Set(result.ColCacheHitRatio, float64(cur.hits-prev.hits)/float64(reads))
	}
	return cur
}

// commitP99 returns the 99th percentile, in nanoseconds, of the WAL batches between two cumulative histograms.
func commitP99(prev, cur metrics.HistogramSnapshot) (float64, bool) {
	if len(cur.Counts) == 0 || cur.Total <= prev.Total {
		return 0, false
	}
	delta := metrics.HistogramSnapshot{Bounds: cur.Bounds, Counts: slices.Clone(cur.Counts), Total: cur.Total - prev.Total}
	if len(prev.Counts) == len(cur.Counts) {
		for i := range delta.Counts {
			delta.Counts[i] -= prev.Counts[i]
		}
	}
	return delta.Percentile(0.99) * float64(time.Second), true
}

// runQueues returns the snapshot's views of the run's own queues.
func runQueues(snapshot mikyu.Metrics, names []string) []metrics.QueueView {
	var out []metrics.QueueView
	for _, q := range snapshot.Queues {
		if slices.Contains(names, q.Name) {
			out = append(out, q)
		}
	}
	return out
}
