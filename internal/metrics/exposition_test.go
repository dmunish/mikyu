package metrics

import (
	"bytes"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/expfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dmunish/mikyu/internal/spec"
)

var updateGolden = flag.Bool("update", false, "rewrite golden files")

func goldenSnapshot() Snapshot {
	age := spec.Duration(24 * time.Hour)
	segment := int64(64 << 20)
	return Snapshot{
		Timestamp: time.Unix(0, 0).UTC(),
		Runtime: RuntimeView{
			Goroutines: 7,
			Heap:       HeapView{Alloc: 1024, Inuse: 2048},
			UptimeSec:  12.5,
		},
		GC:      GCView{Cycles: 3},
		Process: ProcessView{CPUCores: 1.25, RSSBytes: 4096},
		Storage: StorageView{Queues: 2, SizeBytes: 3072},
		Queues: []QueueView{{
			Name:      "events",
			Kind:      "log",
			WALWriter: "ring",
			Counters:  map[string]int64{"records_in": 10, "records_out": 4, "faults": 1, "wal_block_events": 3, "fetch_parks": 42},
			Gauges: map[string]int64{
				"size_bytes": 2048, "segments": 1, "last_offset": 10, "in_flight_appends": 8, "in_flight_reads": 4,
				"wal_blocked_producers": 2, "parked_fetches": 2, "wal_slots_used": 1, "wal_slots": 256,
			},
			Histograms: map[string]HistogramView{
				"append_duration": {Bounds: []float64{0.001, 0.01}, Counts: []uint64{5, 3, 2}, Sum: 0.5, Total: 10},
			},
			Effective: spec.Spec{
				Storage:   spec.StorageSpec{MaxSegment: &segment},
				Retention: spec.RetentionSpec{MaxAge: &age},
			},
		}, {
			Name:     "jobs",
			Kind:     "task",
			Counters: map[string]int64{"enqueues": 5, "enqueue_rejections": 1},
			Gauges: map[string]int64{
				"size_bytes": 1024, "segments": 1, "active": 42, "in_flight": 8, "ready": 30, "delayed": 4, "oldest_ready_age": 1500000000,
				"dead_letters": 2, "checkpoint_lag": 3, "schedule_heap": 40,
			},
		}},
	}
}

// normalizeNewlines makes the golden comparison independent of checkout line endings.
func normalizeNewlines(s string) string { return strings.ReplaceAll(s, "\r\n", "\n") }

// TestExpositionGolden: the rendered surface matches the checked-in golden file.
func TestExpositionGolden(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true, Histograms: true})

	golden := filepath.Join("testdata", "snapshot.prom")
	if *updateGolden {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(golden, []byte(out), 0o644))
		return
	}
	want, err := os.ReadFile(golden)
	require.NoError(t, err)
	assert.Equal(t, normalizeNewlines(string(want)), normalizeNewlines(out))
}

// renderCollector scrapes a SnapshotCollector and renders it as exposition text.
func renderCollector(t *testing.T, snap Snapshot, opts CollectOptions) string {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewSnapshotCollector(func() (Snapshot, error) { return snap, nil }, opts))
	families, err := reg.Gather()
	require.NoError(t, err)
	var buf bytes.Buffer
	for _, mf := range families {
		_, err := expfmt.MetricFamilyToText(&buf, mf)
		require.NoError(t, err)
	}
	return buf.String()
}

func TestExpositionGlobalOnlyByDefault(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{})
	assert.Contains(t, out, "mikyu_runtime_goroutines 7")
	assert.Contains(t, out, "mikyu_storage_queues 2")
	assert.NotContains(t, out, "mikyu_queue_size_bytes")
	assert.NotContains(t, out, "mikyu_queue_records_in_total")
}

func TestExpositionTopNQueues(t *testing.T) {
	snap := Snapshot{
		Queues: []QueueView{
			{Name: "small", Kind: "log", Gauges: map[string]int64{"size_bytes": 1}},
			{Name: "large", Kind: "log", Gauges: map[string]int64{"size_bytes": 100}},
			{Name: "medium", Kind: "log", Gauges: map[string]int64{"size_bytes": 50}},
		},
	}
	out := renderCollector(t, snap, CollectOptions{PerQueue: true, TopNQueues: 2})
	assert.Contains(t, out, `mikyu_queue_size_bytes{kind="log",queue="large"}`)
	assert.Contains(t, out, `mikyu_queue_size_bytes{kind="log",queue="medium"}`)
	assert.NotContains(t, out, `queue="small"`)
}

// TestExpositionOnlyTableRows: a queue exports the rows its kind carries and nothing the table does not know.
func TestExpositionOnlyTableRows(t *testing.T) {
	snap := Snapshot{Queues: []QueueView{
		{Name: "q", Kind: "log", Counters: map[string]int64{"records_in": 1, "custom_ops": 2, "enqueues": 3}},
	}}
	out := renderCollector(t, snap, CollectOptions{PerQueue: true})
	assert.Contains(t, out, `mikyu_queue_records_in_total{kind="log",queue="q"} 1`)
	assert.NotContains(t, out, "custom_ops", "a key outside the table is never exported")
	assert.NotContains(t, out, "mikyu_queue_enqueues_total", "a task row never appears on a log queue")
}

// TestExpositionQueueHistogram: a queue histogram is one native histogram family, never a summary beside it.
func TestExpositionQueueHistogram(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true, Histograms: true})

	assert.Contains(t, out, "# TYPE mikyu_queue_append_duration_seconds histogram")
	assert.Contains(t, out, `mikyu_queue_append_duration_seconds_bucket{kind="log",queue="events",le="0.001"} 5`)
	assert.Contains(t, out, `mikyu_queue_append_duration_seconds_count{kind="log",queue="events"} 10`)
	assert.NotContains(t, out, "quantiles")
	assert.NotContains(t, renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true}), "_bucket")
}

// TestExpositionInfoDials: one info series per queue with sorted label keys.
func TestExpositionInfoDials(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true})

	assert.Equal(t, 1, strings.Count(out, "# TYPE mikyu_queue_info gauge"))
	assert.Equal(t, 2, strings.Count(out, "mikyu_queue_info{"))
	assert.Contains(t, out, `kind="log"`)
	assert.Contains(t, out, `durability="sync"`)
	assert.Contains(t, out, `max_segment="67108864"`)
	assert.Contains(t, out, `retention_age="24h0m0s"`)
	assert.Contains(t, out, `kind="task"`)

	start := strings.Index(out, "mikyu_queue_info{")
	open := strings.Index(out[start:], "{")
	series := out[start+open+1 : start+strings.Index(out[start:], "}")]
	var keys []string
	for pair := range strings.SplitSeq(series, ",") {
		keys = append(keys, strings.SplitN(pair, "=", 2)[0])
	}
	assert.IsIncreasing(t, keys, "label keys must be sorted")
}

// TestExpositionServerFamilies: the wire server is its own family, never a queue,
// and is emitted whether or not per-queue series are on.
func TestExpositionServerFamilies(t *testing.T) {
	snap := Snapshot{
		Queues: []QueueView{{Name: "events", Kind: "log"}},
		Server: ServerView{Connections: 3, ConnectionsRejected: 1, AuthFailures: 2, ZeroCopyBytes: 65536, Ops: []OpView{
			{Op: "append", Calls: 9, Errors: map[string]int64{"queue_not_found": 2}, Duration: lintHistogram},
			{Op: "list_queues", Calls: 4},
		}},
	}
	out := renderCollector(t, snap, CollectOptions{Histograms: true})

	assert.Contains(t, out, `mikyu_server_connections 3`)
	assert.Contains(t, out, `mikyu_server_connections_rejected_total 1`)
	assert.Contains(t, out, `mikyu_server_auth_failures_total 2`)
	assert.Contains(t, out, `mikyu_server_zero_copy_bytes_total 65536`)
	assert.Contains(t, out, `mikyu_server_ops_total{op="append"} 9`)
	assert.Contains(t, out, `mikyu_server_ops_total{op="list_queues"} 4`)
	assert.Contains(t, out, `mikyu_server_op_errors_total{code="queue_not_found",op="append"} 2`)
	assert.Contains(t, out, `mikyu_server_op_duration_seconds_count{op="append"} 7`)
	assert.NotContains(t, out, `queue="server"`)
	assert.NotContains(t, out, "mikyu_queue_", "per-queue series stay off without PerQueue")

	assert.NotContains(t, renderCollector(t, Snapshot{}, CollectOptions{}), "mikyu_server_", "an embedded node has no server")
}

// TestExpositionNoNaNOrInf: no sample value is NaN or infinite.
func TestExpositionNoNaNOrInf(t *testing.T) {
	snap := goldenSnapshot()
	snap.Runtime.UptimeSec = math.NaN()
	snap.Process.CPUCores = math.Inf(1)
	hist := snap.Queues[0].Histograms["append_duration"]
	hist.Sum = math.NaN()
	snap.Queues[0].Histograms["append_duration"] = hist

	out := renderCollector(t, snap, CollectOptions{PerQueue: true, Histograms: true})

	for line := range strings.SplitSeq(out, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		require.NotEmpty(t, fields)
		value := fields[len(fields)-1]
		assert.NotEqual(t, "NaN", value, "sample value is NaN: %s", line)
		assert.NotEqual(t, "+Inf", value, "sample value is +Inf: %s", line)
		assert.NotEqual(t, "-Inf", value, "sample value is -Inf: %s", line)
	}
	assert.Contains(t, out, "mikyu_runtime_uptime_seconds 0")
}

// TestExpositionCounterSuffixInvariant: every counter family ends in _total.
func TestExpositionCounterSuffixInvariant(t *testing.T) {
	snap := goldenSnapshot()
	snap.Queues = append(snap.Queues, QueueView{
		Name:     "custom",
		Kind:     "task",
		Counters: map[string]int64{"already_total": 1, "acks": 2, "faults": 3},
	})
	out := renderCollector(t, snap, CollectOptions{PerQueue: true})

	var counters int
	for line := range strings.SplitSeq(out, "\n") {
		if !strings.HasPrefix(line, "# TYPE ") || !strings.HasSuffix(line, " counter") {
			continue
		}
		counters++
		assert.True(t, strings.HasSuffix(strings.Fields(line)[2], "_total"), "counter family must end in _total: %s", line)
	}
	assert.Positive(t, counters)
}

// TestExpositionFaultsSeries: a faulted queue reports faults; a clean queue does not.
func TestExpositionFaultsSeries(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true})

	assert.Contains(t, out, "# TYPE mikyu_queue_faults_total counter")
	assert.Contains(t, out, `mikyu_queue_faults_total{kind="log",queue="events"} 1`)
	assert.NotContains(t, out, `mikyu_queue_faults_total{kind="task",queue="jobs"}`)

	zero := Snapshot{Queues: []QueueView{{Name: "clean", Kind: "log", Counters: map[string]int64{"faults": 0}}}}
	assert.NotContains(t, renderCollector(t, zero, CollectOptions{PerQueue: true}), "mikyu_queue_faults_total", "a sparse row stays silent at zero")
}

// TestExpositionNilMapsSkipped: a queue with nil maps emits only gauge lines.
func TestExpositionNilMapsSkipped(t *testing.T) {
	snap := Snapshot{Queues: []QueueView{
		{Name: "bare", Kind: "log"},
		{Name: "gauged", Kind: "log", Gauges: map[string]int64{"size_bytes": 1}},
	}}
	out := renderCollector(t, snap, CollectOptions{PerQueue: true, Histograms: true})

	assert.Contains(t, out, `mikyu_queue_size_bytes{kind="log",queue="gauged"} 1`)
	assert.NotContains(t, out, `mikyu_queue_size_bytes{kind="log",queue="bare"}`)
	assert.NotContains(t, out, "_bucket")
	assert.NotContains(t, out, "mikyu_queue_records_in_total")
	assert.NotContains(t, out, "mikyu_queue_faults_total")
}

// TestExpositionTaskSeries: task occupancy reaches Prometheus once, and debug rows stay in the snapshot.
func TestExpositionTaskSeries(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true})

	assert.Contains(t, out, `mikyu_queue_active{kind="task",queue="jobs"} 42`)
	assert.Contains(t, out, `mikyu_queue_in_flight{kind="task",queue="jobs"} 8`)
	assert.Contains(t, out, `mikyu_queue_dead_letters{kind="task",queue="jobs"} 2`)
	assert.Contains(t, out, `mikyu_queue_checkpoint_lag{kind="task",queue="jobs"} 3`)
	assert.Contains(t, out, `mikyu_queue_enqueue_rejections_total{kind="task",queue="jobs"} 1`)
	assert.NotContains(t, out, "schedule_heap", "a debug row is never exported")
}

// TestExpositionCoversSnapshot: every Snapshot leaf is exported or explicitly skipped.
func TestExpositionCoversSnapshot(t *testing.T) {
	covered := make(map[string]bool, len(coveredFields))
	for _, path := range coveredFields {
		require.False(t, covered[path], "duplicate entry in coveredFields: %s", path)
		covered[path] = true
	}
	for path := range skipFields {
		assert.False(t, covered[path], "%s cannot be both covered and skipped", path)
	}

	walkLeaves(reflect.TypeFor[Snapshot](), "Snapshot", func(path string) {
		if covered[path] {
			return
		}
		for skip := range skipFields {
			if strings.HasPrefix(path, skip) {
				return
			}
		}
		t.Errorf("%s is neither covered nor skipped: add it to coveredFields or skipFields", path)
	})
	for path := range covered {
		assert.True(t, strings.HasPrefix(path, "Snapshot."), "covered path %s is not a Snapshot path", path)
	}
}

// TestExpositionBuildInfo: build identity is one labeled series.
func TestExpositionBuildInfo(t *testing.T) {
	snap := goldenSnapshot()
	snap.Build = BuildView{SpecVersion: 1, GoVersion: "go1.27", OS: "linux", Arch: "amd64"}
	out := renderCollector(t, snap, CollectOptions{})

	assert.Contains(t, out,
		`mikyu_build_info{arch="amd64",go_version="go1.27",os="linux",spec_version="1"} 1`)
}

// TestExpositionStorageAndProcess: storage aggregates and process detail are exported.
func TestExpositionStorageAndProcess(t *testing.T) {
	snap := goldenSnapshot()
	snap.Storage = StorageView{
		DataDir: `C:\data\mikyu`, Queues: 2, SizeBytes: 4096,
		WALBytes: 1000, UnflushedBytes: 100, CacheHits: 30, CacheMisses: 2,
	}
	snap.Process = ProcessView{CPUSecondsUser: 1.5, CPUSecondsSys: 0.5, PeakRSSBytes: 4096, Threads: 9, OpenFDs: 21}
	out := renderCollector(t, snap, CollectOptions{})

	assert.Contains(t, out, `data_dir="C:\\data\\mikyu"`)
	assert.Contains(t, out, "mikyu_storage_wal_bytes_total 1000")
	assert.Contains(t, out, "mikyu_storage_wal_unflushed_bytes 100")
	assert.Contains(t, out, "mikyu_storage_cache_hits_total 30")
	assert.Contains(t, out, "mikyu_storage_cache_misses_total 2")
	assert.Contains(t, out, `mikyu_process_cpu_seconds_total{state="user"} 1.5`)
	assert.Contains(t, out, `mikyu_process_cpu_seconds_total{state="sys"} 0.5`)
	assert.Contains(t, out, "mikyu_process_threads 9")
	assert.Contains(t, out, "mikyu_process_open_fds 21")
	assert.Contains(t, out, "mikyu_process_peak_rss_bytes 4096")
	assert.NotContains(t, out, "mikyu_process_rss_bytes", "a current RSS the platform cannot read is absent, not zero")
}

// TestExpositionLockObservers: each observed lock becomes a labeled series.
func TestExpositionLockObservers(t *testing.T) {
	snap := goldenSnapshot()
	snap.Locks = LocksView{
		GlobalWaitSec: 0.25,
		Observers: []LockView{{
			Name: "node.mu", Waits: 4, TotalWaitMs: 2, MaxWaitMs: 1.5, P99WaitMs: 1.2,
		}},
	}
	out := renderCollector(t, snap, CollectOptions{})

	assert.Contains(t, out, "mikyu_lock_global_wait_seconds_total 0.25")
	assert.Contains(t, out, `mikyu_lock_waits_total{lock="node.mu"} 4`)
	assert.Contains(t, out, `mikyu_lock_wait_seconds_total{lock="node.mu"} 0.002`)
	assert.Contains(t, out, `mikyu_lock_wait_seconds_max{lock="node.mu"} 0.0015`)
	assert.NotContains(t, out, `quantile="0.5"} 0.0001`, "lock waits export the tail, not the median")
	assert.Contains(t, out, `mikyu_lock_wait_seconds{lock="node.mu",quantile="0.99"} 0.0012`)
	assert.Contains(t, out, `mikyu_lock_wait_seconds_count{lock="node.mu"} 4`)
	assert.Contains(t, out, `mikyu_lock_wait_seconds_sum{lock="node.mu"} 0.002`)
}

// TestExpositionLockFamiliesOmittedWhenIdle: no observers, no lock families.
func TestExpositionLockFamiliesOmittedWhenIdle(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{})

	assert.Contains(t, out, "mikyu_lock_global_wait_seconds_total")
	assert.NotContains(t, out, "mikyu_lock_waits_total")
	assert.NotContains(t, out, "mikyu_lock_wait_seconds_max")
}

// TestExpositionGroupSeries: consumer groups carry queue and group labels.
func TestExpositionGroupSeries(t *testing.T) {
	snap := goldenSnapshot()
	snap.Queues[0].Groups = []GroupView{{Name: "analytics", Committed: 900, Lag: 100, TimeLag: 2500 * time.Millisecond}}
	out := renderCollector(t, snap, CollectOptions{PerQueue: true})

	assert.Contains(t, out, `mikyu_queue_group_committed{group="analytics",kind="log",queue="events"} 900`)
	assert.Contains(t, out, `mikyu_queue_group_lag{group="analytics",kind="log",queue="events"} 100`)
	assert.Contains(t, out, `mikyu_queue_group_time_lag_seconds{group="analytics",kind="log",queue="events"} 2.5`)
}

// TestExpositionGroupFamiliesOmittedWhenNoGroups: no groups, no group families.
func TestExpositionGroupFamiliesOmittedWhenNoGroups(t *testing.T) {
	assert.NotContains(t, renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true}), "mikyu_queue_group_lag")
}

// TestExpositionNoDerivedRates: rates are the backend's job; the exposition publishes counters only.
func TestExpositionNoDerivedRates(t *testing.T) {
	snap := goldenSnapshot()
	snap.Queues[0].Rates = map[string]float64{"records_in": 1200}
	assert.NotContains(t, renderCollector(t, snap, CollectOptions{PerQueue: true}), "_per_second")
}

// TestExpositionStartTimeOmittedWhenUptimeUnknown: no uptime, no bogus start time.
func TestExpositionStartTimeOmittedWhenUptimeUnknown(t *testing.T) {
	snap := goldenSnapshot()
	snap.Runtime.UptimeSec = 0
	assert.NotContains(t, renderCollector(t, snap, CollectOptions{}), "mikyu_process_start_time_seconds")
}

// TestExpositionWellFormed: every sample belongs to a declared family and uses a
// name that family's type permits. A quantile sample sharing a histogram family
// name, for instance, would fail here.
func TestExpositionWellFormed(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true, Histograms: true})

	types := map[string]string{}
	helps := map[string]bool{}
	for line := range strings.SplitSeq(out, "\n") {
		switch {
		case strings.HasPrefix(line, "# HELP "):
			helps[strings.Fields(line)[2]] = true
		case strings.HasPrefix(line, "# TYPE "):
			f := strings.Fields(line)
			_, dup := types[f[2]]
			require.False(t, dup, "duplicate TYPE for %s", f[2])
			types[f[2]] = f[3]
		}
	}

	allowed := map[string]string{}
	for family, typ := range types {
		allowed[family] = family
		if typ == "histogram" {
			allowed[family+"_bucket"] = family
			allowed[family+"_sum"] = family
			allowed[family+"_count"] = family
		}
		if typ == "summary" {
			allowed[family+"_sum"] = family
			allowed[family+"_count"] = family
		}
	}
	for family := range types {
		assert.True(t, helps[family], "family %s has no HELP line", family)
	}

	for line := range strings.SplitSeq(out, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		require.Len(t, fields, 2, "malformed sample line: %s", line)
		name := fields[0]
		if i := strings.IndexByte(name, '{'); i >= 0 {
			name = name[:i]
		}
		family, ok := allowed[name]
		require.True(t, ok, "sample %q has no declared family", line)
		if name != family {
			assert.Contains(t, []string{"histogram", "summary"}, types[family],
				"%s suffix is only valid on a histogram or summary", strings.TrimPrefix(name, family+"_"))
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		require.NoError(t, err, "unparseable value in: %s", line)
		assert.False(t, math.IsNaN(value) || math.IsInf(value, 0), "non-finite value in: %s", line)
	}
}

// TestExpositionLint: the gathered surface passes promlint's naming and help checks.
func TestExpositionLint(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewSnapshotCollector(
		func() (Snapshot, error) { return goldenSnapshot(), nil },
		CollectOptions{PerQueue: true, Histograms: true},
	))
	problems, err := testutil.GatherAndLint(reg)
	require.NoError(t, err)
	var texts []string
	for _, p := range problems {
		texts = append(texts, p.Metric+": "+p.Text)
	}
	assert.Empty(t, texts, "promlint problems:\n%s", strings.Join(texts, "\n"))
}

// lintHistogram is a representative shape reused by every histogram family.
var lintHistogram = HistogramView{
	Bounds: []float64{0.001, 0.01, 0.1}, Counts: []uint64{3, 2, 1, 1},
	Sum: 0.9, Total: 7, Max: 0.1,
	Recent: RecentView{Count: 7, P50: 0.001, P90: 0.01, P99: 0.05, P999: 0.1, Max: 0.1},
}

// fullSurfaceSnapshot populates every family the exposition can emit — every
// table row, groups, and every global view — so the lint pass sees every published name.
func fullSurfaceSnapshot() Snapshot {
	logQueue := QueueView{Name: "events", Kind: "log", Groups: []GroupView{{Name: "analytics", Committed: 1, Lag: 1}}}
	taskQueue := QueueView{Name: "jobs", Kind: "task"}
	for _, d := range Table {
		for _, q := range []*QueueView{&logQueue, &taskQueue} {
			if !d.Owner.Has(q.Kind) {
				continue
			}
			switch d.Type {
			case TypeCounter:
				if q.Counters == nil {
					q.Counters = map[string]int64{}
				}
				q.Counters[d.Name] = 1
			case TypeGauge:
				if q.Gauges == nil {
					q.Gauges = map[string]int64{}
				}
				q.Gauges[d.Name] = 1
			case TypeHistogram:
				if q.Histograms == nil {
					q.Histograms = map[string]HistogramView{}
				}
				q.Histograms[d.Name] = lintHistogram
			}
		}
	}

	return Snapshot{
		Timestamp: time.Unix(0, 0).UTC(),
		Build:     BuildView{SpecVersion: 1, GoVersion: "go1.27", OS: "linux", Arch: "amd64"},
		Runtime: RuntimeView{
			Goroutines: 7, GOMAXPROCS: 4, UptimeSec: 12.5,
			GoroutineStates: GoroutineStates{Running: 1, Runnable: 2, Waiting: 4},
			Heap:            HeapView{Alloc: 1, Sys: 2, Inuse: 3, Released: 5, Objects: 6, TotalAlloc: 7},
			StackBytes:      1,
			MetadataBytes:   3,
		},
		Process: ProcessView{CPUCores: 1.25, CPUSecondsUser: 1.5, CPUSecondsSys: 0.5, RSSBytes: 4096, PeakRSSBytes: 6144, Threads: 9, OpenFDs: 21, MaxFDs: 1024},
		GC: GCView{
			Cycles: 3, PauseTotalMs: 4, CPUSeconds: 0.75, NextGCBytes: 5, MemLimitBytes: 6,
			Pause: PauseView{P50Ms: 0.1, P90Ms: 0.2, P99Ms: 0.3, MaxMs: 0.4},
		},
		Scheduler: SchedulerView{Latency: LatencyView{P50: 0.1, P90: 0.2, P99: 0.3}},
		Locks: LocksView{
			GlobalWaitSec: 0.25,
			Observers: []LockView{{
				Name: "node.mu", Waits: 4, TotalWaitMs: 2, MaxWaitMs: 1.5, P99WaitMs: 1.2,
			}},
		},
		Storage: StorageView{
			DataDir: "/data/mikyu", Queues: 2, Segments: 3, SizeBytes: 4096,
			CacheBytes: 1, CacheLimit: 2, CacheHits: 30, CacheMisses: 2,
			WALBytes: 1000, UnflushedBytes: 100, OffsetStoreBytes: 7,
			DiskFreeBytes: 1 << 30, DiskTotalBytes: 4 << 30,
		},
		Server: ServerView{Connections: 2, ConnectionsRejected: 1, AuthFailures: 1, Ops: []OpView{
			{Op: "append", Calls: 3, Errors: map[string]int64{"queue_not_found": 1}, Duration: lintHistogram},
		}},
		Queues: []QueueView{logQueue, taskQueue},
	}
}

// TestExpositionEveryRowIsEmitted: each exported table row reaches the scrape under its own family name.
func TestExpositionEveryRowIsEmitted(t *testing.T) {
	out := renderCollector(t, fullSurfaceSnapshot(), CollectOptions{PerQueue: true, Histograms: true})
	for _, d := range Table {
		if d.Debug {
			assert.NotContains(t, out, d.PromName()+"{", "debug row %s is exported", d.Name)
			continue
		}
		assert.Contains(t, out, "# TYPE "+d.PromName()+" "+d.Type.String(), "row %s is not emitted", d.Name)
	}
}

// TestExpositionLintFullSurface: every published family name passes promlint.
func TestExpositionLintFullSurface(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewSnapshotCollector(
		func() (Snapshot, error) { return fullSurfaceSnapshot(), nil },
		CollectOptions{PerQueue: true, Histograms: true},
	))
	problems, err := testutil.GatherAndLint(reg)
	require.NoError(t, err)
	var texts []string
	for _, p := range problems {
		texts = append(texts, p.Metric+": "+p.Text)
	}
	assert.Empty(t, texts, "promlint problems:\n%s", strings.Join(texts, "\n"))
}

// labelAllowlist is every label name the exposition may place on a series.
// The per-sample variable dimensions are queue, group, lock, op, and code; the rest
// are fixed per series, so cardinality stays bounded by the node's queues.
var labelAllowlist = map[string]bool{
	// fixed identity and dial labels on mikyu_queue_info
	"arch": true, "compaction": true, "durability": true, "encryption": true,
	"go_version": true, "kind": true, "lease": true, "max_attempts": true,
	"max_cache": true, "max_dead_letters": true, "max_flush_bytes": true,
	"max_flush_wait": true, "max_in_flight": true, "max_payload": true,
	"max_retention_age": true, "max_retention_bytes": true, "max_segment": true,
	"max_segment_age": true, "os": true, "queue": true, "spec_version": true, "wal_writer": true,
	// variable label dimensions
	"group": true, "lock": true, "state": true, "quantile": true, "le": true,
	// bounded by the wire protocol: one op per opcode, one code per wire error
	"op": true, "code": true,
	// fixed single-value labels
	"data_dir": true,
}

// TestExpositionLabelCardinalityIsBounded: no series carries a label outside
// the allowlist, so a scrape cannot grow unbounded per queue.
func TestExpositionLabelCardinalityIsBounded(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewSnapshotCollector(
		func() (Snapshot, error) { return fullSurfaceSnapshot(), nil },
		CollectOptions{PerQueue: true, Histograms: true},
	))
	families, err := reg.Gather()
	require.NoError(t, err)

	for _, mf := range families {
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				assert.True(t, labelAllowlist[lp.GetName()],
					"family %s carries unlisted label %q", mf.GetName(), lp.GetName())
			}
		}
	}
}

// TestExpositionTopNCap: the daemon's TopN bound keeps per-queue series at 50.
func TestExpositionTopNCap(t *testing.T) {
	queues := make([]QueueView, 60)
	for i := range queues {
		queues[i] = QueueView{
			Name:   fmt.Sprintf("queue-%02d", i),
			Kind:   "log",
			Gauges: map[string]int64{"size_bytes": int64(i + 1)},
		}
	}
	out := renderCollector(t, Snapshot{Queues: queues}, CollectOptions{PerQueue: true, TopNQueues: 50})

	assert.Equal(t, 50, strings.Count(out, `mikyu_queue_size_bytes{kind="log",queue="queue-`))
}

// coveredFields lists every Snapshot leaf the exposition exports, as a series or a label.
var coveredFields = []string{
	"Snapshot.Server.Connections", "Snapshot.Server.ConnectionsRejected", "Snapshot.Server.AuthFailures",
	"Snapshot.Server.ZeroCopyBytes",
	"Snapshot.Server.Ops[].Op", "Snapshot.Server.Ops[].Calls", "Snapshot.Server.Ops[].Errors",
	"Snapshot.Server.Ops[].Duration.Bounds", "Snapshot.Server.Ops[].Duration.Counts",
	"Snapshot.Server.Ops[].Duration.Sum", "Snapshot.Server.Ops[].Duration.Total",
	"Snapshot.Build.SpecVersion", "Snapshot.Build.GoVersion", "Snapshot.Build.OS", "Snapshot.Build.Arch",
	"Snapshot.Runtime.Goroutines", "Snapshot.Runtime.GOMAXPROCS", "Snapshot.Runtime.UptimeSec",
	"Snapshot.Runtime.GoroutineStates.Running", "Snapshot.Runtime.GoroutineStates.Runnable", "Snapshot.Runtime.GoroutineStates.Waiting",
	"Snapshot.Runtime.Heap.Alloc", "Snapshot.Runtime.Heap.Sys", "Snapshot.Runtime.Heap.Inuse",
	"Snapshot.Runtime.Heap.Released", "Snapshot.Runtime.Heap.Objects",
	"Snapshot.Runtime.Heap.TotalAlloc",
	"Snapshot.Runtime.StackBytes", "Snapshot.Runtime.MetadataBytes",
	"Snapshot.Process.CPUSecondsUser", "Snapshot.Process.CPUSecondsSys",
	"Snapshot.Process.RSSBytes", "Snapshot.Process.PeakRSSBytes", "Snapshot.Process.Threads", "Snapshot.Process.OpenFDs",
	"Snapshot.Process.MaxFDs",
	"Snapshot.GC.Cycles", "Snapshot.GC.PauseTotalMs", "Snapshot.GC.CPUSeconds", "Snapshot.GC.NextGCBytes", "Snapshot.GC.MemLimitBytes",
	"Snapshot.GC.Pause.P50Ms", "Snapshot.GC.Pause.P90Ms", "Snapshot.GC.Pause.P99Ms", "Snapshot.GC.Pause.MaxMs",
	"Snapshot.Scheduler.Latency.P50", "Snapshot.Scheduler.Latency.P90", "Snapshot.Scheduler.Latency.P99",
	"Snapshot.Locks.GlobalWaitSec",
	"Snapshot.Locks.Observers[].Name", "Snapshot.Locks.Observers[].Waits", "Snapshot.Locks.Observers[].TotalWaitMs",
	"Snapshot.Locks.Observers[].MaxWaitMs", "Snapshot.Locks.Observers[].P99WaitMs",
	"Snapshot.Storage.DataDir", "Snapshot.Storage.Queues", "Snapshot.Storage.Segments", "Snapshot.Storage.SizeBytes",
	"Snapshot.Storage.CacheBytes", "Snapshot.Storage.CacheLimit", "Snapshot.Storage.CacheHits", "Snapshot.Storage.CacheMisses",
	"Snapshot.Storage.WALBytes", "Snapshot.Storage.UnflushedBytes", "Snapshot.Storage.OffsetStoreBytes",
	"Snapshot.Storage.DiskFreeBytes", "Snapshot.Storage.DiskTotalBytes",
	"Snapshot.Queues[].Name", "Snapshot.Queues[].Kind", "Snapshot.Queues[].Counters", "Snapshot.Queues[].Gauges",
	"Snapshot.Queues[].Histograms", "Snapshot.Queues[].WALWriter",
	"Snapshot.Queues[].Groups[].Name", "Snapshot.Queues[].Groups[].Committed",
	"Snapshot.Queues[].Groups[].Lag", "Snapshot.Queues[].Groups[].TimeLag",
}

// skipFields lists Snapshot paths the exposition deliberately does not export, with a reason.
var skipFields = map[string]string{
	"Snapshot.Disabled":                           "not a measurement; the exporter emits nothing useful when metrics are off",
	"Snapshot.Timestamp":                          "Prometheus timestamps its own scrapes",
	"Snapshot.Session":                            "static session config; the JSON endpoint's job",
	"Snapshot.Queues[].Groups[].Trend":            "windowed judgment; PromQL derives it from the committed and lag series",
	"Snapshot.Queues[].Spec":                      "static config; collapsed into the mikyu_queue_info labels",
	"Snapshot.Queues[].Derived":                   "static config; collapsed into the mikyu_queue_info labels",
	"Snapshot.Queues[].Effective":                 "static config; collapsed into the mikyu_queue_info labels",
	"Snapshot.Process.CPUCores":                   "a rate over the collector's window; rate() over mikyu_process_cpu_seconds_total gives cores over any window",
	"Snapshot.Queues[].Recent":                    "counter increases over the health window; increase() over the counters gives any window",
	"Snapshot.Queues[].Rates":                     "per-second counter increases over one tick; rate() over the counters gives any window",
	"Snapshot.RecentSec":                          "the span the Recent counts cover; it has no meaning without them",
	"Snapshot.Server.Ops[].Duration.Recent.Count": "increase over mikyu_server_op_duration_seconds_count gives any window",
	"Snapshot.Server.Ops[].Duration.Recent.P50":   "histogram_quantile over mikyu_server_op_duration_seconds gives any quantile, over any window",
	"Snapshot.Server.Ops[].Duration.Recent.P90":   "histogram_quantile over mikyu_server_op_duration_seconds gives any quantile, over any window",
	"Snapshot.Server.Ops[].Duration.Recent.P99":   "histogram_quantile over mikyu_server_op_duration_seconds gives any quantile, over any window",
	"Snapshot.Server.Ops[].Duration.Recent.P999":  "histogram_quantile over mikyu_server_op_duration_seconds gives any quantile, over any window",
	"Snapshot.Server.Ops[].Duration.Recent.Max":   "Prometheus histograms carry no max; the buckets bound it",
	"Snapshot.Server.Ops[].Duration.Max":          "Prometheus histograms carry no max; the buckets bound it",
}

// walkLeaves reports every leaf field path of t, using [] for slice elements.
func walkLeaves(t reflect.Type, path string, fn func(string)) {
	for f := range t.Fields() {
		p := path + "." + f.Name
		ft := f.Type
		for ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		switch {
		case ft.Kind() == reflect.Struct && ft != reflect.TypeFor[time.Time]():
			walkLeaves(ft, p, fn)
		case (ft.Kind() == reflect.Slice || ft.Kind() == reflect.Array) &&
			ft.Elem().Kind() == reflect.Struct && ft.Elem() != reflect.TypeFor[time.Time]():
			walkLeaves(ft.Elem(), p+"[]", fn)
		default:
			fn(p)
		}
	}
}

// TestExpositionDurationGaugeInSeconds: a gauge holding nanoseconds is exported in seconds under a _seconds name.
func TestExpositionDurationGaugeInSeconds(t *testing.T) {
	out := renderCollector(t, goldenSnapshot(), CollectOptions{PerQueue: true})
	assert.Contains(t, out, `mikyu_queue_oldest_ready_age_seconds{kind="task",queue="jobs"} 1.5`)
}
