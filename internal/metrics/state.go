package metrics

import (
	"math"
	"time"

	"github.com/dmunish/mikyu/internal/spec"
)

// Health is the derived operational state of a node or queue, not a UI concern.
type Health int

const (
	// HealthOK means every signal present in the snapshot is within bounds.
	HealthOK Health = iota
	// HealthWarn means a signal crossed its warn threshold.
	HealthWarn
	// HealthCritical means a signal crossed its critical threshold.
	HealthCritical
)

// Queue kind labels as they appear in QueueView.Kind.
const (
	kindLog      = "log"
	kindTask     = "task"
	kindInternal = "internal"
)

// Storage gauge names the engine publishes into QueueView.Gauges for every queue.
const (
	gaugeSegments   = "segments"
	gaugeSizeBytes  = "size_bytes"
	gaugeLastOffset = "last_offset"
	gaugeMinOffset  = "min_offset"
)

// Thresholds backing the two health tables below. Ratios are fractions of a
// whole; percent and millisecond thresholds carry their natural units. The
// inclusive (>=) rows treat the boundary as a violation; the strict (>) rows
// leave an exact boundary healthy.
//
//	Queue signals — worst one wins.
//
//	Signal                                   Warn      Critical
//	wal_slots_used / wal_slots               >= 0.5    >= 0.9
//	recent enqueue_rejections                > 0
//	recent dead_lettered                     > 0
//	recent dead_letters_dropped                        > 0
//	recent corrupt_reads                               > 0
//	wal_blocked_producers                    > 0
//	log queue: group stalled / falling behind any
//	log queue: group retention share         > 0.5     > 0.9
//	log queue: group committed < min_offset            any
//	task queue: dead_letters                 > 0
//	task queue: active / max_in_flight       >= 0.8    >= 0.95
//	task queue: oldest_ready_age             >= 1m     >= 10m
//	task queue: hold p99 / lease             >= 0.8
//
//	Node signals — worst one wins over the worst queue's state.
//
//	Signal                                Warn     Critical
//	storage.cache_bytes / cache_limit     >= 0.95
//	gc.pause.p99_ms                       > 10     > 50
//	process.cpu_cores / gomaxprocs        > 0.8    > 0.95
//	process.open_fds / max_fds            >= 0.8   >= 0.95
//	storage.disk used / disk total        >= 0.9   >= 0.95
//
// A group's lag grades on its trend over the health window, not its size, since
// a healthy lag scales with throughput: a group with records waiting and no commit
// in the window is stalled, and one whose lag grew in records and in time is
// falling behind. Its size only matters against retention (RetentionShare), where
// the group is about to lose records it has not read.
//
// Event counters grade on Recent, their increase over the last HealthWindow, so an
// event degrades its queue for a minute rather than until the node restarts. A
// dropped dead letter is data loss and a corrupt read is data damage, so both are critical.
//
// A signal sitting at zero reads as absent rather than as a violation, so a
// quiet queue is always healthy and an unconfigured bound never trips a ratio.
//
// The WAL's byte fill is not a signal: on the sync path staged bytes climb toward
// max_flush_bytes before every group commit, so a busy, healthy queue samples it
// anywhere in [0, 1]. It measures batching, not pressure. max_in_flight bounds
// every active task, leased or waiting, so saturation divides active, not in_flight.
const (
	walFillWarn = 0.5
	walFillCrit = 0.9
	lagWarn     = 0.5
	lagCrit     = 0.9
	activeWarn  = 0.8
	activeCrit  = 0.95
	cacheWarn   = 0.95
	pauseWarnMs = 10
	pauseCritMs = 50
	cpuWarn     = 0.8
	cpuCrit     = 0.95
	fdWarn      = 0.8
	fdCrit      = 0.95
	diskWarn    = 0.9
	diskCrit    = 0.95
	leaseWarn   = 0.8
	// A ready task no worker took for a whole health window means consumers are not keeping up.
	readyAgeWarn = HealthWindow
	readyAgeCrit = 10 * time.Minute
)

// String names the state the way the UI speaks it.
func (h Health) String() string {
	switch h {
	case HealthWarn:
		return "degraded"
	case HealthCritical:
		return "critical"
	default:
		return "healthy"
	}
}

// IsLog reports whether the queue is a log queue.
func (q QueueView) IsLog() bool { return q.Kind == kindLog }

// IsTask reports whether the queue is a task queue.
func (q QueueView) IsTask() bool { return q.Kind == kindTask }

// IsInternal reports whether the view is a non-queue instrument scope, not a queue.
func (q QueueView) IsInternal() bool { return q.Kind == kindInternal }

// Records is how many records the queue retains: the readable range, a task queue's bookkeeping records included.
func (q QueueView) Records() int64 { return max(q.LastOffset()-q.MinOffset(), 0) }

// SizeBytes is the queue's on-disk footprint.
func (q QueueView) SizeBytes() int64 { return q.Gauges[gaugeSizeBytes] }

// Segments is the queue's segment count.
func (q QueueView) Segments() int64 { return q.Gauges[gaugeSegments] }

// LastOffset is the next offset the queue will hand out.
func (q QueueView) LastOffset() int64 { return q.Gauges[gaugeLastOffset] }

// MinOffset is the oldest offset the queue still retains.
func (q QueueView) MinOffset() int64 { return q.Gauges[gaugeMinOffset] }

// EffectiveSpec resolves the queue's stored spec over the session and built-in layers.
func (q QueueView) EffectiveSpec(session spec.Spec) spec.Spec {
	return q.Spec.Effective(session, spec.Builtin())
}

// MaxInFlight is the task queue's bound on active tasks, or 0 when unset.
func (q QueueView) MaxInFlight() int64 { return uint32OrZero(q.Effective.Task.MaxInFlight) }

// MaxDeadLetters is the task queue's dead-letter bound, or 0 when unset.
func (q QueueView) MaxDeadLetters() int64 { return uint32OrZero(q.Effective.Task.MaxDeadLetters) }

// MaxAttempts is the task queue's attempt bound, or 0 when unset.
func (q QueueView) MaxAttempts() int64 { return uint32OrZero(q.Effective.Task.MaxAttempts) }

// Lease is the task queue's visibility timeout, or 0 when unset.
func (q QueueView) Lease() time.Duration {
	if q.Effective.Task.Lease == nil {
		return 0
	}
	return q.Effective.Task.Lease.Duration()
}

// RetentionShare is how near retention is to deleting a group's oldest unread record, by age or by size; 0 when unbounded.
func (q QueueView) RetentionShare(g GroupView) float64 {
	share := 0.0
	if age := q.Effective.Retention.MaxAge; age != nil && age.Duration() > 0 {
		share = fraction(g.TimeLag.Seconds(), age.Duration().Seconds())
	}
	if b := q.Effective.Retention.MaxBytes; b != nil && *b > 0 {
		share = max(share, fraction(float64(g.Lag), float64(q.LastOffset()-q.MinOffset())))
	}
	return share
}

// LeaseUse is the recent p99 hold time as a fraction of the lease: near 1, workers' tasks start expiring under them.
func (q QueueView) LeaseUse() float64 {
	return fraction(q.Histograms["hold_duration"].Recent.P99, q.Lease().Seconds())
}

// MaxTimeLag is the age of the oldest record any consumer group has not committed.
func (q QueueView) MaxTimeLag() time.Duration {
	var worst time.Duration
	for _, g := range q.Groups {
		worst = max(worst, g.TimeLag)
	}
	return worst
}

// GroupHealth grades a group by its trend and by how close retention is to deleting what it has not read.
func GroupHealth(q QueueView, g GroupView) Health {
	if g.Committed < uint64(q.MinOffset()) {
		return HealthCritical
	}
	h := above(q.RetentionShare(g), lagWarn, lagCrit)
	if g.Trend == TrendStalled || g.Trend == TrendFallingBehind {
		h = worst(h, HealthWarn)
	}
	return h
}

// QueueHealth derives one queue's state from a single snapshot; the collector has already folded the history it needs into Recent.
func QueueHealth(q QueueView) Health {
	h := atOrAbove(q.Backpressure().WALChannelFill, walFillWarn, walFillCrit)
	h = worst(h, present(q.Recent["enqueue_rejections"]))
	h = worst(h, present(q.Recent["dead_lettered"]))
	if q.Recent["dead_letters_dropped"] > 0 || q.Recent["corrupt_reads"] > 0 {
		h = HealthCritical
	}
	h = worst(h, present(q.Producers().BlockedOnWAL))
	if q.IsTask() {
		tasks := q.Tasks()
		h = worst(h, present(tasks.DeadLetters))
		h = worst(h, atOrAbove(tasks.OldestReady.Seconds(), readyAgeWarn.Seconds(), readyAgeCrit.Seconds()))
		h = worst(h, atLeast(q.LeaseUse(), leaseWarn))
		return worst(h, atOrAbove(
			fraction(float64(tasks.Active), float64(q.MaxInFlight())), activeWarn, activeCrit))
	}
	for _, g := range q.Groups {
		h = worst(h, GroupHealth(q, g))
	}
	return h
}

// NodeHealth derives the node's state from its own signals, then from its worst queue's.
func NodeHealth(s Snapshot) Health {
	h := atLeast(fraction(float64(s.Storage.CacheBytes), float64(s.Storage.CacheLimit)), cacheWarn)
	h = worst(h, above(s.GC.Pause.P99Ms, pauseWarnMs, pauseCritMs))
	h = worst(h, above(fraction(s.Process.CPUCores, float64(s.Runtime.GOMAXPROCS)), cpuWarn, cpuCrit))
	h = worst(h, atOrAbove(fraction(float64(s.Process.OpenFDs), float64(s.Process.MaxFDs)), fdWarn, fdCrit))
	h = worst(h, atOrAbove(DiskUse(s.Storage), diskWarn, diskCrit))
	for q := range s.ResolveQueues() {
		h = worst(h, QueueHealth(q))
	}
	return h
}

// DiskUse is the used share of the data directory's filesystem, as this process sees it; 0 when unknown.
func DiskUse(s StorageView) float64 {
	return fraction(float64(s.DiskTotalBytes-s.DiskFreeBytes), float64(s.DiskTotalBytes))
}

// worst returns the more severe of two states.
func worst(a, b Health) Health {
	if b > a {
		return b
	}
	return a
}

// atOrAbove grades against inclusive thresholds, so a boundary itself trips.
func atOrAbove(value, warn, crit float64) Health {
	switch {
	case finite(value) && value >= crit:
		return HealthCritical
	case finite(value) && value >= warn:
		return HealthWarn
	default:
		return HealthOK
	}
}

// above grades against strict thresholds, so an exact boundary stays healthy.
func above(value, warn, crit float64) Health {
	switch {
	case finite(value) && value > crit:
		return HealthCritical
	case finite(value) && value > warn:
		return HealthWarn
	default:
		return HealthOK
	}
}

// atLeast grades against a single inclusive threshold with no critical step.
func atLeast(value, warn float64) Health {
	if finite(value) && value >= warn {
		return HealthWarn
	}
	return HealthOK
}

// present warns once an event counter has fired at least once.
func present(events int64) Health {
	if events > 0 {
		return HealthWarn
	}
	return HealthOK
}

// finite rejects a non-finite reading, so a broken instrument reads as absent rather than as an outage.
func finite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

// fraction divides part by whole, treating an absent whole as no signal.
func fraction(part, whole float64) float64 {
	if whole <= 0 {
		return 0
	}
	return part / whole
}

// uint32OrZero dereferences an optional spec field.
func uint32OrZero(v *uint32) int64 {
	if v == nil {
		return 0
	}
	return int64(*v)
}
