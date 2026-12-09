package metrics

import (
	"iter"
	"slices"
	"strings"
	"time"

	"github.com/dmunish/mikyu/internal/spec"
)

// Snapshot is the immutable state of a Mikyu node at one instant.
type Snapshot struct {
	Disabled  bool          `json:"disabled,omitempty"`
	Timestamp time.Time     `json:"timestamp"`
	Build     BuildView     `json:"build"`
	Runtime   RuntimeView   `json:"runtime"`
	Process   ProcessView   `json:"process"`
	GC        GCView        `json:"gc"`
	Scheduler SchedulerView `json:"scheduler"`
	Locks     LocksView     `json:"locks"`
	Session   spec.Spec     `json:"session,omitzero"`
	Storage   StorageView   `json:"storage"`
	Server    ServerView    `json:"server,omitzero"`
	Queues    []QueueView   `json:"queues"`
	// RecentSec is how many seconds each queue's Recent counts cover, at most HealthWindow.
	RecentSec float64 `json:"recent_seconds,omitempty"`
}

// HealthWindow is how far back an event counts toward health; an older event no longer degrades its queue.
const HealthWindow = time.Minute

// BuildView identifies the binary that produced the snapshot.
type BuildView struct {
	SpecVersion uint16 `json:"spec_version"`
	GoVersion   string `json:"go_version"`
	OS          string `json:"os"`
	Arch        string `json:"arch"`
}

// RuntimeView reports Go runtime gauges and memory classes.
type RuntimeView struct {
	Goroutines      int             `json:"goroutines"`
	GOMAXPROCS      int             `json:"gomaxprocs"`
	GoroutineStates GoroutineStates `json:"goroutine_states"`
	Heap            HeapView        `json:"heap"`
	StackBytes      int64           `json:"stack_bytes"`    // goroutine stacks in use
	MetadataBytes   int64           `json:"metadata_bytes"` // allocator metadata in use
	UptimeSec       float64         `json:"uptime_seconds"`
}

// GoroutineStates counts goroutines by scheduling state.
type GoroutineStates struct {
	Running  int64 `json:"running"`
	Runnable int64 `json:"runnable"`
	Waiting  int64 `json:"waiting"`
}

// HeapView reports Go heap accounting in bytes.
type HeapView struct {
	Alloc      int64 `json:"alloc"`
	Sys        int64 `json:"sys"`
	Inuse      int64 `json:"inuse"`
	Released   int64 `json:"released"`
	Objects    int64 `json:"objects"`
	TotalAlloc int64 `json:"total_alloc"`
}

// ProcessView reports process-level resource gauges.
type ProcessView struct {
	CPUCores       float64 `json:"cpu_cores"` // busy cores over the last collector interval
	CPUSecondsUser float64 `json:"cpu_seconds_user"`
	CPUSecondsSys  float64 `json:"cpu_seconds_sys"`
	RSSBytes       int64   `json:"rss_bytes"`      // current; 0 where the platform cannot read it
	PeakRSSBytes   int64   `json:"peak_rss_bytes"` // largest since the process started
	Threads        int64   `json:"threads"`
	OpenFDs        int64   `json:"open_fds"`
	MaxFDs         int64   `json:"max_fds"` // soft limit; 0 where the platform sets none
}

// GCView reports garbage-collector pacing and pause distributions.
type GCView struct {
	Cycles        int64     `json:"cycles"`
	PauseTotalMs  float64   `json:"pause_total_ms"`
	CPUSeconds    float64   `json:"cpu_seconds"` // runtime estimate, advanced at the end of each cycle
	NextGCBytes   int64     `json:"next_gc_bytes"`
	MemLimitBytes int64     `json:"mem_limit_bytes"`
	Pause         PauseView `json:"pause"`
}

// PauseView reports GC stop-the-world pause percentiles over the last HealthWindow, in milliseconds.
type PauseView struct {
	P50Ms float64 `json:"p50_ms"`
	P90Ms float64 `json:"p90_ms"`
	P99Ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
}

// SchedulerView reports Go scheduler latency distributions.
type SchedulerView struct {
	Latency LatencyView `json:"latency"`
}

// LatencyView reports percentile latencies over the last HealthWindow, in seconds.
type LatencyView struct {
	P50 float64 `json:"p50"`
	P90 float64 `json:"p90"`
	P99 float64 `json:"p99"`
}

// LocksView reports lock contention, globally and per observer.
type LocksView struct {
	GlobalWaitSec float64    `json:"global_wait_seconds"`
	Observers     []LockView `json:"observers,omitempty"`
}

// LockView reports one observed lock's contention history.
type LockView struct {
	Name        string  `json:"name"`
	Waits       int64   `json:"waits"`
	TotalWaitMs float64 `json:"total_wait_ms"`
	MaxWaitMs   float64 `json:"max_wait_ms"` // longest wait over the last HealthWindow
	P99WaitMs   float64 `json:"p99_wait_ms"` // over the last HealthWindow
}

// StorageView reports aggregate on-disk and cache storage gauges.
type StorageView struct {
	DataDir          string `json:"data_dir,omitempty"`
	Queues           int    `json:"queues"`
	Segments         int64  `json:"segments"`
	SizeBytes        int64  `json:"size_bytes"`
	CacheBytes       int64  `json:"cache_bytes"`
	CacheLimit       int64  `json:"cache_limit"`
	CacheHits        int64  `json:"cache_hits"`
	CacheMisses      int64  `json:"cache_misses"`
	WALBytes         int64  `json:"wal_bytes"`           // accepted into every queue's WAL, cumulative
	UnflushedBytes   int64  `json:"wal_unflushed_bytes"` // accepted and not yet durable
	OffsetStoreBytes int64  `json:"offset_store_bytes"`
	DiskFreeBytes    int64  `json:"disk_free_bytes,omitempty"`  // free to this process on the data dir's filesystem; 0 = unknown
	DiskTotalBytes   int64  `json:"disk_total_bytes,omitempty"` // size of that filesystem; 0 = unknown
}

// The wire server's scope and the instruments it holds. Per-op series are
// Labeled by op name, and errors by op and wire error name.
const (
	ServerScope               = "server"
	ServerConnections         = "connections"
	ServerConnectionsRejected = "connections_rejected"
	ServerAuthFailures        = "auth_failures"
	ServerZeroCopyBytes       = "zero_copy_bytes"
	ServerOps                 = "ops"
	ServerOpErrors            = "op_errors"
	ServerOpDuration          = "op_duration"
)

// ServerView reports the wire server: connections and every operation it dispatched.
type ServerView struct {
	Connections         int64    `json:"connections"`
	ConnectionsRejected int64    `json:"connections_rejected"`
	AuthFailures        int64    `json:"auth_failures"`
	ZeroCopyBytes       int64    `json:"zero_copy_bytes"` // payload bytes sent from segment files by sendfile/TransmitFile
	Ops                 []OpView `json:"ops,omitempty"`
}

// OpView reports one wire operation: calls, failures by wire error, and latency.
type OpView struct {
	Op     string           `json:"op"`
	Calls  int64            `json:"calls"`
	Errors map[string]int64 `json:"errors,omitempty"`
	// Duration covers calls that never long-polled; a parked fetch or dequeue measures its client's wait, not the server.
	Duration HistogramView `json:"duration,omitzero"`
}

// QueueView is a queue's spec and instrument readings; its typed views are methods over the readings.
type QueueView struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	// Spec is the queue's stored spec, sparse; Derived and Effective are derived
	// from it over the session and built-in layers, never published as facts.
	Spec       spec.Spec                `json:"spec,omitzero"`
	Derived    spec.Spec                `json:"derived,omitzero"`
	Effective  spec.Spec                `json:"effective,omitzero"`
	Counters   map[string]int64         `json:"counters,omitempty"`
	Gauges     map[string]int64         `json:"gauges,omitempty"`
	Histograms map[string]HistogramView `json:"histograms,omitempty"`
	Groups     []GroupView              `json:"groups,omitempty"`
	// WALWriter names the write path the queue's WAL runs on: ring (io_uring), iocp, or pool.
	WALWriter string `json:"wal_writer,omitempty"`
	// Rates holds each counter's per-second increase over the collector's last tick.
	Rates map[string]float64 `json:"rates,omitempty"`
	// Recent holds each counter's increase over the health window, omitting counters that did not move.
	Recent map[string]int64 `json:"recent,omitempty"`
}

// HistogramView is a histogram's cumulative buckets, which Prometheus exports, and its recent quantiles.
type HistogramView struct {
	Bounds []float64  `json:"bounds"`
	Counts []uint64   `json:"counts"`
	Sum    float64    `json:"sum"`
	Total  uint64     `json:"total"`
	Max    float64    `json:"max"` // largest observation since start
	Recent RecentView `json:"recent,omitzero"`
}

// RecentView summarizes the observations of the last HealthWindow.
type RecentView struct {
	Count uint64  `json:"count"`
	P50   float64 `json:"p50"`
	P90   float64 `json:"p90"`
	P99   float64 `json:"p99"`
	P999  float64 `json:"p999"`
	Max   float64 `json:"max"`
}

// ProducerView reports producer concurrency and WAL backpressure.
type ProducerView struct {
	InFlight     int64
	BlockedOnWAL int64
	BlockEvents  int64
}

// ConsumerView reports consumer concurrency and parked long-polls.
type ConsumerView struct {
	InFlight       int64
	ParkedFetches  int64
	ParkedDequeues int64
	FetchParks     int64
	DequeueParks   int64
}

// BackpressureView reports the flow-control signals a queue raises when it cannot keep up.
type BackpressureView struct {
	WALChannelFill     float64 // async WAL slots in use, as a fraction of the bound
	WALUnflushedBytes  int64   // bytes accepted and not yet durable: the async loss window
	EnqueueRejections  int64
	DeadLettered       int64
	DeadLettersDropped int64
}

// TaskView reports task-queue occupancy and checkpoint health.
type TaskView struct {
	Active         int64
	InFlight       int64
	Ready          int64
	Delayed        int64
	OldestReady    time.Duration // how long the longest-waiting ready task has been due
	DeadLetters    int64
	CheckpointLag  int64
	ScheduleHeap   int64
	Uncheckpointed int64
}

// Producers reads the queue's producer-side readings.
func (q QueueView) Producers() ProducerView {
	return ProducerView{
		InFlight:     q.Gauges["in_flight_appends"],
		BlockedOnWAL: q.Gauges["wal_blocked_producers"],
		BlockEvents:  q.Counters["wal_block_events"],
	}
}

// Consumers reads the queue's consumer-side readings.
func (q QueueView) Consumers() ConsumerView {
	return ConsumerView{
		InFlight:       q.Gauges["in_flight_reads"],
		ParkedFetches:  q.Gauges["parked_fetches"],
		ParkedDequeues: q.Gauges["parked_dequeues"],
		FetchParks:     q.Counters["fetch_parks"],
		DequeueParks:   q.Counters["dequeue_parks"],
	}
}

// Backpressure reads the queue's flow-control signals.
func (q QueueView) Backpressure() BackpressureView {
	return BackpressureView{
		WALChannelFill:     fraction(float64(q.Gauges["wal_slots_used"]), float64(q.Gauges["wal_slots"])),
		WALUnflushedBytes:  q.Gauges["wal_unflushed_bytes"],
		EnqueueRejections:  q.Counters["enqueue_rejections"],
		DeadLettered:       q.Counters["dead_lettered"],
		DeadLettersDropped: q.Counters["dead_letters_dropped"],
	}
}

// Tasks reads a task queue's occupancy.
func (q QueueView) Tasks() TaskView {
	return TaskView{
		Active:         q.Gauges["active"],
		InFlight:       q.Gauges["in_flight"],
		Ready:          q.Gauges["ready"],
		Delayed:        q.Gauges["delayed"],
		OldestReady:    time.Duration(q.Gauges["oldest_ready_age"]),
		DeadLetters:    q.Gauges["dead_letters"],
		CheckpointLag:  q.Gauges["checkpoint_lag"],
		ScheduleHeap:   q.Gauges["schedule_heap"],
		Uncheckpointed: q.Gauges["uncheckpointed"],
	}
}

// GroupView is a consumer group's committed position and how far it trails the log.
type GroupView struct {
	Name      string        `json:"name"`
	Committed uint64        `json:"committed"`       // the next offset the group will read
	Lag       uint64        `json:"lag"`             // published records the group has not committed
	TimeLag   time.Duration `json:"time_lag"`        // age of the oldest record the group has not committed; 0 when caught up
	Trend     GroupTrend    `json:"trend,omitempty"` // how the group moved over the health window
}

// GroupTrend classifies a consumer group's progress over the health window, the way Burrow does.
type GroupTrend string

// Group trends; an empty trend means the window is too short to judge.
const (
	TrendKeepingUp     GroupTrend = "keeping_up"     // caught up, or lag not growing
	TrendFallingBehind GroupTrend = "falling_behind" // committing, but lag grew in records and in time
	TrendStalled       GroupTrend = "stalled"        // records waiting and no commit in the window
)

// IterQueues yields each queue view in name order, log before task on a shared name.
func (s Snapshot) IterQueues() iter.Seq[QueueView] {
	queues := slices.Clone(s.Queues)
	slices.SortFunc(queues, compareQueues)
	return slices.Values(queues)
}

// compareQueues orders queue views by name, then kind, so log/x precedes task/x.
func compareQueues(a, b QueueView) int {
	if c := strings.Compare(a.Name, b.Name); c != 0 {
		return c
	}
	return strings.Compare(a.Kind, b.Kind)
}

// Queue returns the named queue view; a name held by both kinds resolves log-first.
func (s Snapshot) Queue(name string) (QueueView, bool) {
	var found QueueView
	ok := false
	for _, q := range s.Queues {
		if q.Name != name {
			continue
		}
		if q.IsLog() {
			return q, true
		}
		if !ok {
			found, ok = q, true
		}
	}
	return found, ok
}

// QueueOf returns the view of the queue with this kind and name.
func (s Snapshot) QueueOf(kind, name string) (QueueView, bool) {
	for _, q := range s.Queues {
		if q.Kind == kind && q.Name == name {
			return q, true
		}
	}
	return QueueView{}, false
}

// ResolveQueue returns the named queue view with its effective spec derived.
func (s Snapshot) ResolveQueue(name string) (QueueView, bool) {
	q, ok := s.Queue(name)
	if !ok {
		return QueueView{}, false
	}
	q.Effective = q.EffectiveSpec(s.Session)
	return q, true
}

// ResolveQueues yields every queue view with its effective spec derived, in name order.
func (s Snapshot) ResolveQueues() iter.Seq[QueueView] {
	return func(yield func(QueueView) bool) {
		for q := range s.IterQueues() {
			q.Effective = q.EffectiveSpec(s.Session)
			if !yield(q) {
				return
			}
		}
	}
}
