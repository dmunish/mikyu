package metrics

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/dmunish/mikyu/internal/spec"
)

// CollectOptions controls which series a scrape of a SnapshotCollector includes.
type CollectOptions struct {
	PerQueue   bool
	TopNQueues int
	Histograms bool
}

// SnapshotSource supplies the snapshot a scrape renders.
type SnapshotSource func() (Snapshot, error)

// SnapshotCollector renders one Snapshot per scrape as Prometheus metrics.
type SnapshotCollector struct {
	src  SnapshotSource
	opts CollectOptions

	descMu sync.Mutex
	descs  map[string]*prometheus.Desc
}

// NewSnapshotCollector builds a collector that calls src once per scrape.
func NewSnapshotCollector(src SnapshotSource, opts CollectOptions) *SnapshotCollector {
	return &SnapshotCollector{src: src, opts: opts, descs: make(map[string]*prometheus.Desc)}
}

// Describe sends nothing: the collector's families derive from the snapshot.
func (c *SnapshotCollector) Describe(chan<- *prometheus.Desc) {}

// Collect renders the current snapshot.
func (c *SnapshotCollector) Collect(ch chan<- prometheus.Metric) {
	snap, err := c.src()
	if err != nil {
		return
	}
	e := exposition{c: c, ch: ch}
	e.build(snap)
	e.runtime(snap)
	e.process(snap)
	e.gc(snap)
	e.scheduler(snap)
	e.locks(snap)
	e.storage(snap)
	e.server(snap, c.opts)
	if c.opts.PerQueue {
		e.queues(snap, c.opts)
	}
}

// exposition emits one snapshot's series through a metric channel.
type exposition struct {
	c  *SnapshotCollector
	ch chan<- prometheus.Metric
}

// series emits one plain gauge or counter sample.
func (e exposition) series(name, help string, typ dto.MetricType, value float64, labels ...[2]string) {
	m := &dto.Metric{Label: labelPairs(labels)}
	switch typ {
	case dto.MetricType_COUNTER:
		m.Counter = &dto.Counter{Value: new(coerce(value))}
	case dto.MetricType_GAUGE:
		m.Gauge = &dto.Gauge{Value: new(coerce(value))}
	default:
		panic("exposition: unsupported series type " + typ.String())
	}
	e.send(name, help, m)
}

// histogram emits one cumulative histogram sample.
func (e exposition) histogram(name, help string, h HistogramView, labels ...[2]string) {
	m := &dto.Metric{Label: labelPairs(labels)}
	hist := &dto.Histogram{SampleSum: new(coerce(h.Sum))}
	var cumulative uint64
	for i, bound := range h.Bounds {
		if i < len(h.Counts) {
			cumulative += h.Counts[i]
		}
		hist.Bucket = append(hist.Bucket, &dto.Bucket{
			UpperBound:      new(bound),
			CumulativeCount: new(cumulative),
		})
	}
	var overflow uint64
	if len(h.Counts) > len(h.Bounds) {
		overflow = h.Counts[len(h.Bounds)]
	}
	if cumulative+overflow > h.Total {
		h.Total = cumulative + overflow
	}
	hist.SampleCount = new(h.Total)
	m.Histogram = hist
	e.send(name, help, m)
}

// quantiles emits one summary sample carrying precomputed quantiles. expfmt
// always renders _sum and _count, so callers pass real values whenever the
// snapshot carries them; a summary without count data renders zeros.
func (e exposition) quantiles(name, help string, count uint64, sum float64, qs [][2]float64, labels ...[2]string) {
	m := &dto.Metric{Label: labelPairs(labels)}
	m.Summary = &dto.Summary{
		SampleCount: new(count),
		SampleSum:   new(coerce(sum)),
	}
	for _, q := range qs {
		m.Summary.Quantile = append(m.Summary.Quantile, &dto.Quantile{
			Quantile: new(q[0]),
			Value:    new(coerce(q[1])),
		})
	}
	e.send(name, help, m)
}

// send wraps one dto metric for the registry. The family descriptor is built
// once per collector: Gather reads the family's name and help from it, and a
// family's name, help, and label set never vary across scrapes.
func (e exposition) send(name, help string, m *dto.Metric) {
	e.ch <- snapshotMetric{desc: e.c.desc(name, help, m.Label), metric: m}
}

// desc returns the cached family descriptor, building it on first use.
func (c *SnapshotCollector) desc(name, help string, labels []*dto.LabelPair) *prometheus.Desc {
	c.descMu.Lock()
	d, ok := c.descs[name]
	c.descMu.Unlock()
	if ok {
		return d
	}
	names := make([]string, len(labels))
	for i, lp := range labels {
		names[i] = lp.GetName()
	}
	d = prometheus.NewDesc(name, help, names, nil)
	c.descMu.Lock()
	c.descs[name] = d
	c.descMu.Unlock()
	return d
}

// snapshotMetric adapts a hand-built dto.Metric to the prometheus.Metric interface.
type snapshotMetric struct {
	desc   *prometheus.Desc
	metric *dto.Metric
}

func (m snapshotMetric) Desc() *prometheus.Desc { return m.desc }

func (m snapshotMetric) Write(dst *dto.Metric) error {
	dst.Label = m.metric.Label
	dst.Counter = m.metric.Counter
	dst.Gauge = m.metric.Gauge
	dst.Histogram = m.metric.Histogram
	dst.Summary = m.metric.Summary
	dst.TimestampMs = m.metric.TimestampMs
	return nil
}

// labelPairs renders label pairs sorted by name, as the registry's consistency check expects.
func labelPairs(labels [][2]string) []*dto.LabelPair {
	pairs := make([]*dto.LabelPair, len(labels))
	for i, kv := range labels {
		pairs[i] = &dto.LabelPair{Name: new(kv[0]), Value: new(kv[1])}
	}
	slices.SortFunc(pairs, func(a, b *dto.LabelPair) int {
		return strings.Compare(a.GetName(), b.GetName())
	})
	return pairs
}

// coerce maps non-finite readings to zero, matching the exposition format's ban on them.
func coerce(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

//go:fix inline
func floatPtr(v float64) *float64 { return new(v) }

//go:fix inline
func uint64Ptr(v uint64) *uint64 { return new(v) }

//go:fix inline
func stringPtr(v string) *string { return new(v) }

// build emits build and identity metadata.
func (e exposition) build(s Snapshot) {
	e.series("mikyu_build_info", "Build and platform identity of this node.", dto.MetricType_GAUGE, 1,
		[2]string{"spec_version", strconv.FormatUint(uint64(s.Build.SpecVersion), 10)},
		[2]string{"go_version", s.Build.GoVersion},
		[2]string{"os", s.Build.OS},
		[2]string{"arch", s.Build.Arch},
	)
}

// runtime emits goroutine counts and Go memory classes.
func (e exposition) runtime(s Snapshot) {
	e.series("mikyu_runtime_goroutines", "Goroutines in the process.", dto.MetricType_GAUGE, float64(s.Runtime.Goroutines))
	e.series("mikyu_runtime_goroutines_running", "Goroutines currently running.", dto.MetricType_GAUGE, float64(s.Runtime.GoroutineStates.Running))
	e.series("mikyu_runtime_goroutines_runnable", "Goroutines runnable but not running.", dto.MetricType_GAUGE, float64(s.Runtime.GoroutineStates.Runnable))
	e.series("mikyu_runtime_goroutines_waiting", "Goroutines blocked or idle.", dto.MetricType_GAUGE, float64(s.Runtime.GoroutineStates.Waiting))
	e.series("mikyu_runtime_gomaxprocs", "GOMAXPROCS as seen by the runtime.", dto.MetricType_GAUGE, float64(s.Runtime.GOMAXPROCS))
	e.series("mikyu_runtime_uptime_seconds", "Seconds since this node opened.", dto.MetricType_GAUGE, s.Runtime.UptimeSec)
	e.series("mikyu_runtime_heap_alloc_bytes", "Bytes of live heap objects.", dto.MetricType_GAUGE, float64(s.Runtime.Heap.Alloc))
	e.series("mikyu_runtime_heap_sys_bytes", "Bytes of heap obtained from the OS.", dto.MetricType_GAUGE, float64(s.Runtime.Heap.Sys))
	e.series("mikyu_runtime_heap_inuse_bytes", "Bytes in in-use heap spans.", dto.MetricType_GAUGE, float64(s.Runtime.Heap.Inuse))
	e.series("mikyu_runtime_heap_released_bytes", "Bytes of heap returned to the OS.", dto.MetricType_GAUGE, float64(s.Runtime.Heap.Released))
	e.series("mikyu_runtime_heap_objects", "Live heap objects.", dto.MetricType_GAUGE, float64(s.Runtime.Heap.Objects))
	e.series("mikyu_runtime_heap_total_alloc_bytes_total", "Bytes of heap objects allocated since start.", dto.MetricType_COUNTER, float64(s.Runtime.Heap.TotalAlloc))
	e.series("mikyu_runtime_stack_bytes", "Bytes in goroutine stacks.", dto.MetricType_GAUGE, float64(s.Runtime.StackBytes))
	e.series("mikyu_runtime_metadata_bytes", "Bytes of allocator metadata in use.", dto.MetricType_GAUGE, float64(s.Runtime.MetadataBytes))
}

// process emits process-level resource readings.
func (e exposition) process(s Snapshot) {
	e.series("mikyu_process_cpu_seconds_total", "CPU time consumed by the process.", dto.MetricType_COUNTER, s.Process.CPUSecondsUser, [2]string{"state", "user"})
	e.series("mikyu_process_cpu_seconds_total", "CPU time consumed by the process.", dto.MetricType_COUNTER, s.Process.CPUSecondsSys, [2]string{"state", "sys"})
	if s.Process.RSSBytes > 0 {
		e.series("mikyu_process_rss_bytes", "Current resident set size in bytes.", dto.MetricType_GAUGE, float64(s.Process.RSSBytes))
	}
	e.series("mikyu_process_peak_rss_bytes", "Largest resident set size since the process started, in bytes.", dto.MetricType_GAUGE, float64(s.Process.PeakRSSBytes))
	e.series("mikyu_process_threads", "OS threads in the process.", dto.MetricType_GAUGE, float64(s.Process.Threads))
	e.series("mikyu_process_open_fds", "Open file descriptors.", dto.MetricType_GAUGE, float64(s.Process.OpenFDs))
	if s.Process.MaxFDs > 0 {
		e.series("mikyu_process_max_fds", "Soft limit on open file descriptors.", dto.MetricType_GAUGE, float64(s.Process.MaxFDs))
	}
	if s.Runtime.UptimeSec > 0 && !s.Timestamp.IsZero() {
		start := float64(s.Timestamp.Add(-time.Duration(s.Runtime.UptimeSec * float64(time.Second))).Unix())
		if start > 0 {
			e.series("mikyu_process_start_time_seconds", "Unix time this process started.", dto.MetricType_GAUGE, start)
		}
	}
}

// gc emits collector pacing and stop-the-world pause distribution.
func (e exposition) gc(s Snapshot) {
	e.series("mikyu_gc_cycles_total", "Completed garbage collection cycles.", dto.MetricType_COUNTER, float64(s.GC.Cycles))
	e.series("mikyu_gc_cpu_seconds_total", "Estimated CPU time spent on garbage collection, advanced at the end of each cycle.", dto.MetricType_COUNTER, s.GC.CPUSeconds)
	e.series("mikyu_gc_pause_total_seconds_total", "Cumulative stop-the-world pause time.", dto.MetricType_COUNTER, millis(s.GC.PauseTotalMs))
	e.quantiles("mikyu_gc_pause_seconds", "Stop-the-world pause distribution over the last minute, in seconds.", 0, 0, [][2]float64{
		{0.5, millis(s.GC.Pause.P50Ms)},
		{0.9, millis(s.GC.Pause.P90Ms)},
		{0.99, millis(s.GC.Pause.P99Ms)},
	})
	e.series("mikyu_gc_pause_seconds_max", "Worst stop-the-world pause over the last minute.", dto.MetricType_GAUGE, millis(s.GC.Pause.MaxMs))
	e.series("mikyu_gc_next_bytes", "Heap goal for the next collection.", dto.MetricType_GAUGE, float64(s.GC.NextGCBytes))
	e.series("mikyu_gc_mem_limit_bytes", "GOMEMLIMIT in bytes, 0 when unlimited.", dto.MetricType_GAUGE, float64(s.GC.MemLimitBytes))
}

// scheduler emits goroutine scheduling latency distribution.
func (e exposition) scheduler(s Snapshot) {
	e.quantiles("mikyu_scheduler_latency_seconds", "Time goroutines spend runnable before running, over the last minute.", 0, 0, [][2]float64{
		{0.5, s.Scheduler.Latency.P50},
		{0.9, s.Scheduler.Latency.P90},
		{0.99, s.Scheduler.Latency.P99},
	})
}

// locks emits aggregate and per-observer lock contention.
func (e exposition) locks(s Snapshot) {
	e.series("mikyu_lock_global_wait_seconds_total", "Seconds the runtime spent waiting on all mutexes.", dto.MetricType_COUNTER, s.Locks.GlobalWaitSec)
	if len(s.Locks.Observers) == 0 {
		return
	}
	for _, v := range s.Locks.Observers {
		lock := [2]string{"lock", v.Name}
		e.series("mikyu_lock_waits_total", "Contended lock acquisitions.", dto.MetricType_COUNTER, float64(v.Waits), lock)
		e.series("mikyu_lock_wait_seconds_total", "Seconds spent waiting to acquire observed locks.", dto.MetricType_COUNTER, millis(v.TotalWaitMs), lock)
		e.series("mikyu_lock_wait_seconds_max", "Longest wait on an observed lock over the last minute.", dto.MetricType_GAUGE, millis(v.MaxWaitMs), lock)
		e.quantiles("mikyu_lock_wait_seconds", "Wait-time distribution per observed lock; quantiles cover the last minute.",
			uint64(v.Waits), millis(v.TotalWaitMs), [][2]float64{
				{0.99, millis(v.P99WaitMs)},
			}, lock)
	}
}

// storage emits node-wide storage aggregates and the data directory.
func (e exposition) storage(s Snapshot) {
	e.series("mikyu_storage_info", "Storage root of this node.", dto.MetricType_GAUGE, 1, [2]string{"data_dir", s.Storage.DataDir})
	e.series("mikyu_storage_queues", "Queues in this data directory.", dto.MetricType_GAUGE, float64(s.Storage.Queues))
	e.series("mikyu_storage_segments", "Segments across all queues.", dto.MetricType_GAUGE, float64(s.Storage.Segments))
	e.series("mikyu_storage_size_bytes", "On-disk bytes across all queues.", dto.MetricType_GAUGE, float64(s.Storage.SizeBytes))
	e.series("mikyu_storage_cache_bytes", "Bytes held in read caches.", dto.MetricType_GAUGE, float64(s.Storage.CacheBytes))
	e.series("mikyu_storage_cache_limit_bytes", "Byte budget for all read caches.", dto.MetricType_GAUGE, float64(s.Storage.CacheLimit))
	e.series("mikyu_storage_cache_hits_total", "Read cache hits.", dto.MetricType_COUNTER, float64(s.Storage.CacheHits))
	e.series("mikyu_storage_cache_misses_total", "Read cache misses.", dto.MetricType_COUNTER, float64(s.Storage.CacheMisses))
	e.series("mikyu_storage_wal_bytes_total", "Bytes accepted into every queue's WAL.", dto.MetricType_COUNTER, float64(s.Storage.WALBytes))
	e.series("mikyu_storage_wal_unflushed_bytes", "Bytes accepted into a WAL and not yet durable.", dto.MetricType_GAUGE, float64(s.Storage.UnflushedBytes))
	e.series("mikyu_storage_offset_store_bytes", "Bytes of consumer-group offset store.", dto.MetricType_GAUGE, float64(s.Storage.OffsetStoreBytes))
	if s.Storage.DiskTotalBytes > 0 {
		e.series("mikyu_storage_disk_free_bytes", "Bytes free to the node on the data directory's filesystem.", dto.MetricType_GAUGE, float64(s.Storage.DiskFreeBytes))
		e.series("mikyu_storage_disk_total_bytes", "Size of the data directory's filesystem.", dto.MetricType_GAUGE, float64(s.Storage.DiskTotalBytes))
	}
}

// server emits the wire server's connections and per-op calls, errors, and latency.
// A node serving no wire clients (embedded) has no server scope and emits nothing.
func (e exposition) server(s Snapshot, opts CollectOptions) {
	v := s.Server
	if len(v.Ops) == 0 && v.Connections == 0 && v.ConnectionsRejected == 0 && v.AuthFailures == 0 {
		return
	}
	e.row(ServerConnections, float64(v.Connections))
	e.row(ServerConnectionsRejected, float64(v.ConnectionsRejected))
	e.row(ServerAuthFailures, float64(v.AuthFailures))
	e.row(ServerZeroCopyBytes, float64(v.ZeroCopyBytes))
	for _, o := range v.Ops {
		e.row(ServerOps, float64(o.Calls), [2]string{"op", o.Op})
	}
	for _, o := range v.Ops {
		for _, code := range slices.Sorted(maps.Keys(o.Errors)) {
			e.row(ServerOpErrors, float64(o.Errors[code]), [2]string{"op", o.Op}, [2]string{"code", code})
		}
	}
	if !opts.Histograms {
		return
	}
	d := mustLookup(ServerOpDuration)
	for _, o := range v.Ops {
		if len(o.Duration.Bounds) > 0 {
			e.histogram(d.PromName(), d.Help, o.Duration, [2]string{"op", o.Op})
		}
	}
}

// queues emits the per-queue families: identity, every table row, and groups.
func (e exposition) queues(s Snapshot, opts CollectOptions) {
	queues := selectQueues(s.Queues, opts.TopNQueues)
	if len(queues) == 0 {
		return
	}
	e.queueInfo(queues)
	for _, d := range Table {
		if d.Owner == OwnerServer || d.Debug || (d.Type == TypeHistogram && !opts.Histograms) {
			continue
		}
		for _, q := range queues {
			e.queueRow(d, q)
		}
	}
	e.queueGroups(queues)
}

// queueRow emits one table row's sample for a queue that carries and holds it.
func (e exposition) queueRow(d Def, q QueueView) {
	if !d.Owner.Has(q.Kind) {
		return
	}
	switch d.Type {
	case TypeCounter:
		if v, ok := q.Counters[d.Name]; ok && (!d.Sparse || v > 0) {
			e.series(d.PromName(), d.Help, dto.MetricType_COUNTER, float64(v), queueLabels(q)...)
		}
	case TypeGauge:
		if v, ok := q.Gauges[d.Name]; ok && (!d.Sparse || v != 0) {
			value := float64(v)
			if d.Unit == UnitNanos {
				value /= 1e9
			}
			e.series(d.PromName(), d.Help, dto.MetricType_GAUGE, value, queueLabels(q)...)
		}
	case TypeHistogram:
		if h, ok := q.Histograms[d.Name]; ok {
			e.histogram(d.PromName(), d.Help, h, queueLabels(q)...)
		}
	}
}

// row emits one sample of a plain counter or gauge row under its table name and help.
func (e exposition) row(name string, value float64, labels ...[2]string) {
	d := mustLookup(name)
	typ := dto.MetricType_GAUGE
	if d.Type == TypeCounter {
		typ = dto.MetricType_COUNTER
	}
	e.series(d.PromName(), d.Help, typ, value, labels...)
}

// mustLookup returns a row the exposition names directly; a missing row is a build-time bug.
func mustLookup(name string) Def {
	d, ok := Lookup(name)
	if !ok {
		panic("metrics: no table row named " + name)
	}
	return d
}

// queueInfo emits one info series per queue, config collapsed into labels.
func (e exposition) queueInfo(queues []QueueView) {
	for _, q := range queues {
		if q.Kind == kindInternal {
			continue // a non-queue scope carries no configuration
		}
		e.series("mikyu_queue_info", "Effective configuration of the queue.", dto.MetricType_GAUGE, 1, infoPairs(q)...)
	}
}

// queueGroups emits consumer-group positions; a group is one extra label dimension.
func (e exposition) queueGroups(queues []QueueView) {
	for _, q := range queues {
		for _, g := range q.Groups {
			labels := append(queueLabels(q), [2]string{"group", g.Name})
			e.series("mikyu_queue_group_committed", "Next offset a consumer group will read.", dto.MetricType_GAUGE, float64(g.Committed), labels...)
			e.series("mikyu_queue_group_lag", "Published records a consumer group has not committed.", dto.MetricType_GAUGE, float64(g.Lag), labels...)
			e.series("mikyu_queue_group_time_lag_seconds", "Age of the oldest record a consumer group has not committed.", dto.MetricType_GAUGE, g.TimeLag.Seconds(), labels...)
		}
	}
}

// queueLabels identifies one queue's series: its name and kind, since log/x and task/x are distinct queues.
func queueLabels(q QueueView) [][2]string {
	if q.Kind == "" {
		return [][2]string{{"queue", q.Name}}
	}
	return [][2]string{{"queue", q.Name}, {"kind", q.Kind}}
}

// millis converts a millisecond reading to seconds.
func millis(ms float64) float64 { return ms / 1e3 }

// infoPairs returns a queue's identity and effective configuration as label pairs.
func infoPairs(q QueueView) [][2]string {
	s := spec.Resolve(q.Effective)
	dials := map[string]string{
		"compaction":          s.Storage.Compaction.String(),
		"durability":          s.Storage.Durability.String(),
		"encryption":          s.Storage.Encryption.String(),
		"lease":               s.Task.Lease.String(),
		"max_attempts":        formatUint32(derefUint32(s.Task.MaxAttempts)),
		"max_cache":           formatInt64(derefInt64(s.Storage.MaxCache)),
		"max_dead_letters":    formatUint32(derefUint32(s.Task.MaxDeadLetters)),
		"max_flush_bytes":     formatInt64(derefInt64(s.Flush.MaxBytes)),
		"max_flush_wait":      s.Flush.MaxWait.String(),
		"max_in_flight":       formatUint32(derefUint32(s.Task.MaxInFlight)),
		"max_payload":         formatInt64(derefInt64(s.Storage.MaxPayload)),
		"max_retention_age":   s.Retention.MaxAge.String(),
		"max_retention_bytes": formatInt64(derefInt64(s.Retention.MaxBytes)),
		"max_segment":         formatInt64(derefInt64(s.Storage.MaxSegment)),
		"max_segment_age":     s.Storage.MaxSegmentAge.String(),
		"wal_writer":          q.WALWriter,
	}
	pairs := make([][2]string, 0, len(dials)+2)
	pairs = append(pairs, queueLabels(q)...)
	for _, k := range slices.Sorted(maps.Keys(dials)) {
		pairs = append(pairs, [2]string{k, dials[k]})
	}
	return pairs
}

func derefInt64(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

func formatUint32(v uint32) string { return strconv.FormatUint(uint64(v), 10) }

func formatInt64(v int64) string { return strconv.FormatInt(v, 10) }

func derefUint32(p *uint32) uint32 {
	if p == nil {
		return 0
	}
	return *p
}

// selectQueues keeps the topN largest queues by on-disk size, all of them when topN is zero.
func selectQueues(queues []QueueView, topN int) []QueueView {
	out := slices.Clone(queues)
	slices.SortFunc(out, func(a, b QueueView) int {
		if d := cmp.Compare(b.Gauges["size_bytes"], a.Gauges["size_bytes"]); d != 0 {
			return d
		}
		return compareQueues(a, b)
	})
	if topN > 0 && len(out) > topN {
		out = out[:topN]
	}
	return out
}
