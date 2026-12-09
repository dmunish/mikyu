package metrics

import (
	"math"
	"testing"
	"time"

	"github.com/dmunish/mikyu/internal/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// logQueue builds a calm log queue that individual tests degrade one signal at a time.
func logQueue(mutate ...func(*QueueView)) QueueView {
	q := QueueView{
		Name: "events",
		Kind: kindLog,
		Gauges: map[string]int64{
			gaugeSegments: 3, gaugeSizeBytes: 4096,
			gaugeLastOffset: 1000, gaugeMinOffset: 0,
		},
		Groups: []GroupView{{Name: "workers", Committed: 1000, Lag: 0}},
	}
	for _, m := range mutate {
		m(&q)
	}
	return q
}

// taskQueue builds a calm task queue whose max_in_flight bounds its active tasks at 100.
func taskQueue(mutate ...func(*QueueView)) QueueView {
	max, lease := uint32(100), spec.Duration(30*time.Second)
	q := QueueView{
		Name: "jobs",
		Kind: kindTask,
		Gauges: map[string]int64{
			gaugeSegments: 2, gaugeSizeBytes: 2048, "active": 40, "in_flight": 10, "ready": 30,
		},
		Effective: spec.Spec{Task: spec.TaskSpec{MaxInFlight: &max, Lease: &lease}},
	}
	for _, m := range mutate {
		m(&q)
	}
	return q
}

func TestQueueHealthSignals(t *testing.T) {
	tests := []struct {
		name  string
		queue QueueView
		want  Health
	}{
		// The WAL slot fill grades inclusively.
		{"wal channel fill below warn", logQueue(withSlots(49, 100)), HealthOK},
		{"wal channel fill at warn", logQueue(withSlots(50, 100)), HealthWarn},
		{"wal channel fill between", logQueue(withSlots(89, 100)), HealthWarn},
		{"wal channel fill at crit", logQueue(withSlots(90, 100)), HealthCritical},
		{"wal channel fill above crit", logQueue(withSlots(100, 100)), HealthCritical},
		{"no slot bound is no signal", logQueue(withSlots(5, 0)), HealthOK},

		// Event counters warn once, and stay warned.
		{"enqueue rejected within the window", taskQueue(withRecent("enqueue_rejections", 1)), HealthWarn},
		{"dead lettered within the window", taskQueue(withRecent("dead_lettered", 1)), HealthWarn},
		{"dead letter dropped within the window", taskQueue(withRecent("dead_letters_dropped", 1)), HealthCritical},
		{"corrupt read within the window", logQueue(withRecent("corrupt_reads", 1)), HealthCritical},
		{"an old event no longer degrades", taskQueue(func(q *QueueView) {
			q.Counters = map[string]int64{"enqueue_rejections": 9, "dead_lettered": 9, "dead_letters_dropped": 9}
		}), HealthOK},
		{"blocked producers", logQueue(func(q *QueueView) { q.Gauges["wal_blocked_producers"] = 3 }), HealthWarn},

		// A large lag alone is healthy: it scales with throughput.
		{"unbounded retention ignores lag size", logQueue(withLag(999)), HealthOK},

		// Under a byte bound, lag grades strictly against the retained range.
		{"lag at warn boundary stays ok", logQueue(withRetentionBytes, withLag(500)), HealthOK},
		{"lag just over warn", logQueue(withRetentionBytes, withLag(501)), HealthWarn},
		{"lag at crit boundary stays warn", logQueue(withRetentionBytes, withLag(900)), HealthWarn},
		{"lag just over crit", logQueue(withRetentionBytes, withLag(901)), HealthCritical},

		// Under an age bound, time lag grades against it.
		{"time lag under half the age bound", logQueue(withRetentionAge(time.Hour), withTimeLag(30*time.Minute)), HealthOK},
		{"time lag past half the age bound", logQueue(withRetentionAge(time.Hour), withTimeLag(31*time.Minute)), HealthWarn},
		{"time lag near the age bound", logQueue(withRetentionAge(time.Hour), withTimeLag(55*time.Minute)), HealthCritical},

		// Trends over the health window.
		{"stalled group", logQueue(withLag(10), withTrend(TrendStalled)), HealthWarn},
		{"falling behind", logQueue(withLag(10), withTrend(TrendFallingBehind)), HealthWarn},
		{"keeping up", logQueue(withLag(10), withTrend(TrendKeepingUp)), HealthOK},
		{"retention passed the group", logQueue(func(q *QueueView) {
			q.Gauges[gaugeMinOffset] = 200
			q.Groups[0].Committed, q.Groups[0].Lag = 100, 900
		}), HealthCritical},
		{"empty queue is no signal", logQueue(func(q *QueueView) {
			q.Gauges[gaugeLastOffset] = 0
			q.Groups[0].Committed, q.Groups[0].Lag = 0, 0
		}), HealthOK},
		{"worst group wins", logQueue(
			withRetentionBytes,
			withLag(1),
			func(q *QueueView) { q.Groups = append(q.Groups, GroupView{Name: "slow", Committed: 50, Lag: 950}) },
		), HealthCritical},

		// Task-only signals.
		{"task dead lettered", taskQueue(func(q *QueueView) { q.Gauges["dead_letters"] = 1 }), HealthWarn},
		{"ready task waiting under a minute", taskQueue(withOldestReady(59 * time.Second)), HealthOK},
		{"ready task waiting a minute", taskQueue(withOldestReady(time.Minute)), HealthWarn},
		{"ready task waiting ten minutes", taskQueue(withOldestReady(10 * time.Minute)), HealthCritical},
		{"hold well inside the lease", taskQueue(withHoldP99(10 * time.Second)), HealthOK},
		{"hold p99 at most of the lease", taskQueue(withHoldP99(24 * time.Second)), HealthWarn},
		{"active below warn", taskQueue(withActive(79, 0)), HealthOK},
		{"active at warn", taskQueue(withActive(80, 0)), HealthWarn},
		{"active at crit", taskQueue(withActive(95, 0)), HealthCritical},
		{"bound reached with nothing leased", taskQueue(withActive(100, 0)), HealthCritical},
		{"leases alone never saturate", taskQueue(withActive(40, 40)), HealthOK},
		{"task without bound ignores ratio", taskQueue(
			func(q *QueueView) { q.Gauges["active"] = 5000; q.Effective = spec.Spec{} },
		), HealthOK},
		{"task dead letters beat in flight", taskQueue(
			func(q *QueueView) { q.Gauges["dead_letters"] = 4; q.Gauges["active"] = 99 },
		), HealthCritical},

		// A zero value and a quiet snapshot are both healthy.
		{"zero queue view", QueueView{}, HealthOK},
		{"quiet log queue", logQueue(), HealthOK},
		{"quiet task queue", taskQueue(), HealthOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, QueueHealth(tt.queue))
		})
	}
}

// withRecent records one counter's increase over the health window.
func withRecent(counter string, n int64) func(*QueueView) {
	return func(q *QueueView) { q.Recent = map[string]int64{counter: n} }
}

// withActive sets a task queue's active tasks and how many of them are leased.
func withActive(active, inFlight int64) func(*QueueView) {
	return func(q *QueueView) {
		q.Gauges["active"], q.Gauges["in_flight"], q.Gauges["ready"] = active, inFlight, active-inFlight
	}
}

// withHoldP99 sets the recent p99 time workers held a delivery, against the fixture's 30 s lease.
func withHoldP99(d time.Duration) func(*QueueView) {
	return func(q *QueueView) {
		q.Histograms = map[string]HistogramView{"hold_duration": {Recent: RecentView{Count: 100, P99: d.Seconds()}}}
	}
}

// withOldestReady sets how long the oldest due task has waited for a worker.
func withOldestReady(age time.Duration) func(*QueueView) {
	return func(q *QueueView) { q.Gauges["oldest_ready_age"] = int64(age) }
}

// withSlots sets how many of the async WAL's slots are in use.
func withSlots(used, total int64) func(*QueueView) {
	return func(q *QueueView) { q.Gauges["wal_slots_used"], q.Gauges["wal_slots"] = used, total }
}

// withLag places the first consumer group lag records behind the head of a 1000-record queue.
func withLag(lag uint64) func(*QueueView) {
	return func(q *QueueView) { q.Groups[0].Committed, q.Groups[0].Lag = 1000-lag, lag }
}

// withTimeLag sets the first group's time lag.
func withTimeLag(d time.Duration) func(*QueueView) {
	return func(q *QueueView) { q.Groups[0].TimeLag = d }
}

// withTrend sets the first group's trend over the health window.
func withTrend(trend GroupTrend) func(*QueueView) {
	return func(q *QueueView) { q.Groups[0].Trend = trend }
}

// withRetentionBytes bounds the queue's retention by size.
func withRetentionBytes(q *QueueView) {
	b := int64(1 << 30)
	q.Effective.Retention.MaxBytes = &b
}

// withRetentionAge bounds the queue's retention by age.
func withRetentionAge(age time.Duration) func(*QueueView) {
	return func(q *QueueView) {
		d := spec.Duration(age)
		q.Effective.Retention.MaxAge = &d
	}
}

func TestNodeHealthSignals(t *testing.T) {
	tests := []struct {
		name  string
		build func(*Snapshot)
		want  Health
	}{
		{"quiet node", func(*Snapshot) {}, HealthOK},
		{"cache below warn", func(s *Snapshot) { s.Storage.CacheBytes, s.Storage.CacheLimit = 949, 1000 }, HealthOK},
		{"cache at warn", func(s *Snapshot) { s.Storage.CacheBytes, s.Storage.CacheLimit = 950, 1000 }, HealthWarn},
		{"cache full", func(s *Snapshot) { s.Storage.CacheBytes, s.Storage.CacheLimit = 1000, 1000 }, HealthWarn},
		{"no cache limit is no signal", func(s *Snapshot) { s.Storage.CacheBytes, s.Storage.CacheLimit = 1<<40, 0 }, HealthOK},
		{"gc pause at warn boundary stays ok", func(s *Snapshot) { s.GC.Pause.P99Ms = 10 }, HealthOK},
		{"gc pause over warn", func(s *Snapshot) { s.GC.Pause.P99Ms = 10.1 }, HealthWarn},
		{"gc pause at crit boundary stays warn", func(s *Snapshot) { s.GC.Pause.P99Ms = 50 }, HealthWarn},
		{"gc pause over crit", func(s *Snapshot) { s.GC.Pause.P99Ms = 50.1 }, HealthCritical},
		{"cpu at warn boundary stays ok", func(s *Snapshot) { s.Process.CPUCores, s.Runtime.GOMAXPROCS = 8, 10 }, HealthOK},
		{"cpu over warn", func(s *Snapshot) { s.Process.CPUCores, s.Runtime.GOMAXPROCS = 8.1, 10 }, HealthWarn},
		{"cpu at crit boundary stays warn", func(s *Snapshot) { s.Process.CPUCores, s.Runtime.GOMAXPROCS = 9.5, 10 }, HealthWarn},
		{"cpu over crit", func(s *Snapshot) { s.Process.CPUCores, s.Runtime.GOMAXPROCS = 9.6, 10 }, HealthCritical},
		{"one busy core of eight is healthy", func(s *Snapshot) { s.Process.CPUCores, s.Runtime.GOMAXPROCS = 1, 8 }, HealthOK},
		{"cpu without gomaxprocs is no signal", func(s *Snapshot) { s.Process.CPUCores = 64 }, HealthOK},
		{"fds below warn", func(s *Snapshot) { s.Process.OpenFDs, s.Process.MaxFDs = 79, 100 }, HealthOK},
		{"fds at warn", func(s *Snapshot) { s.Process.OpenFDs, s.Process.MaxFDs = 80, 100 }, HealthWarn},
		{"fds at crit", func(s *Snapshot) { s.Process.OpenFDs, s.Process.MaxFDs = 95, 100 }, HealthCritical},
		{"fds without a limit is no signal", func(s *Snapshot) { s.Process.OpenFDs = 1 << 20 }, HealthOK},
		{"disk below warn", func(s *Snapshot) { s.Storage.DiskFreeBytes, s.Storage.DiskTotalBytes = 11, 100 }, HealthOK},
		{"disk at warn", func(s *Snapshot) { s.Storage.DiskFreeBytes, s.Storage.DiskTotalBytes = 10, 100 }, HealthWarn},
		{"disk at crit", func(s *Snapshot) { s.Storage.DiskFreeBytes, s.Storage.DiskTotalBytes = 5, 100 }, HealthCritical},
		{"unknown disk is no signal", func(s *Snapshot) { s.Storage.DiskFreeBytes = 0 }, HealthOK},
		{"worst signal wins", func(s *Snapshot) {
			s.Process.CPUCores, s.Runtime.GOMAXPROCS = 4, 4
			s.GC.Pause.P99Ms = 60
		}, HealthCritical},
		{"degraded queue degrades node", func(s *Snapshot) {
			s.Queues = []QueueView{logQueue(withSlots(60, 100))}
		}, HealthWarn},
		{"calm queues leave node calm", func(s *Snapshot) {
			s.Queues = []QueueView{logQueue(), taskQueue()}
		}, HealthOK},
		{"node beats calm queue on gc", func(s *Snapshot) {
			s.GC.Pause.P99Ms = 51
			s.Queues = []QueueView{logQueue()}
		}, HealthCritical},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var snap Snapshot
			tt.build(&snap)
			assert.Equal(t, tt.want, NodeHealth(snap))
		})
	}
}

// TestQueueHealthIgnoresNonFinite: a broken instrument reads as absent, not as an outage.
func TestQueueHealthIgnoresNonFinite(t *testing.T) {
	snap := Snapshot{GC: GCView{Pause: PauseView{P99Ms: math.NaN()}}, Process: ProcessView{CPUCores: math.Inf(1)}, Runtime: RuntimeView{GOMAXPROCS: 4}}
	assert.Equal(t, HealthOK, NodeHealth(snap))
}

func TestHealthString(t *testing.T) {
	assert.Equal(t, "healthy", HealthOK.String())
	assert.Equal(t, "degraded", HealthWarn.String())
	assert.Equal(t, "critical", HealthCritical.String())
	assert.Equal(t, "healthy", Health(42).String())
}

func TestQueueAccessors(t *testing.T) {
	q := logQueue()
	assert.True(t, q.IsLog())
	assert.False(t, q.IsTask())
	assert.False(t, q.IsInternal())
	assert.True(t, QueueView{Kind: kindInternal}.IsInternal())
	assert.Equal(t, int64(1000), q.Records())
	assert.Equal(t, int64(800), logQueue(func(q *QueueView) { q.Gauges[gaugeMinOffset] = 200 }).Records())
	assert.Equal(t, int64(4096), q.SizeBytes())
	assert.Equal(t, int64(3), q.Segments())
	assert.Equal(t, int64(1000), q.LastOffset())
	assert.Zero(t, q.MinOffset())

	// Optional spec fields read as zero rather than panicking or lying.
	assert.Zero(t, QueueView{}.MaxInFlight())
	assert.Zero(t, QueueView{}.MaxDeadLetters())
	assert.Zero(t, QueueView{}.MaxAttempts())
	assert.Zero(t, QueueView{}.Lease())

	lease, attempts, dlq := spec.Duration(30*time.Second), uint32(5), uint32(100000)
	task := QueueView{Kind: kindTask, Effective: spec.Spec{
		Task: spec.TaskSpec{Lease: &lease, MaxAttempts: &attempts, MaxDeadLetters: &dlq},
	}}
	assert.True(t, task.IsTask())
	assert.Equal(t, 30*time.Second, task.Lease())
	assert.Equal(t, int64(5), task.MaxAttempts())
	assert.Equal(t, int64(100000), task.MaxDeadLetters())
}

func TestRetentionShare(t *testing.T) {
	share := func(q QueueView) float64 { return q.RetentionShare(q.Groups[0]) }
	require.Zero(t, share(logQueue(withLag(900))), "unbounded retention never fills")
	assert.InDelta(t, 0.25, share(logQueue(withRetentionBytes, withLag(250))), 1e-9)
	assert.InDelta(t, 0.5, share(logQueue(withRetentionAge(time.Hour), withTimeLag(30*time.Minute))), 1e-9)
	assert.InDelta(t, 0.75, share(logQueue(
		withRetentionBytes, withLag(250), withRetentionAge(time.Hour), withTimeLag(45*time.Minute),
	)), 1e-9, "the nearer bound wins")
	assert.Zero(t, share(logQueue(withRetentionBytes, withLag(10), func(q *QueueView) { q.Gauges[gaugeLastOffset] = 0 })),
		"an empty retained range yields no ratio")
}

func TestMaxTimeLag(t *testing.T) {
	assert.Zero(t, QueueView{}.MaxTimeLag())
	assert.Equal(t, 9*time.Second, logQueue(
		withTimeLag(2*time.Second),
		func(q *QueueView) { q.Groups = append(q.Groups, GroupView{TimeLag: 9 * time.Second}) },
	).MaxTimeLag())
}
