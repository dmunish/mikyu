package metrics

import (
	"fmt"
	"slices"
)

// Type is an instrument's kind.
type Type int

const (
	TypeCounter Type = iota
	TypeGauge
	TypeHistogram
)

// String names the type the way Prometheus does.
func (t Type) String() string {
	switch t {
	case TypeCounter:
		return "counter"
	case TypeGauge:
		return "gauge"
	case TypeHistogram:
		return "histogram"
	default:
		return fmt.Sprintf("type(%d)", int(t))
	}
}

// Unit is what one reading of an instrument measures.
type Unit int

const (
	UnitCount Unit = iota
	UnitBytes
	UnitSeconds
	UnitOffset
	UnitNanos // a gauge holding a duration, exported in seconds
)

// Owner says which scopes carry a row: every queue, one kind of queue, or the wire server.
type Owner int

const (
	OwnerQueue Owner = iota
	OwnerLog
	OwnerTask
	OwnerServer
)

// Has reports whether a queue of this kind carries the row.
func (o Owner) Has(kind string) bool {
	switch o {
	case OwnerQueue:
		return kind == kindLog || kind == kindTask
	case OwnerLog:
		return kind == kindLog
	case OwnerTask:
		return kind == kindTask
	default:
		return false
	}
}

// Def is one instrument: its key in a scope, what it measures, who carries it, and its documentation.
type Def struct {
	Name   string
	Type   Type
	Unit   Unit
	Owner  Owner
	Labels []string // label names of a Labeled instrument, in key order
	Help   string
	Sparse bool // exported only while non-zero, so a healthy node stays silent
	Debug  bool // kept in the snapshot for diagnosis, never exported
}

// PromName is the Prometheus family name the row renders as.
func (d Def) PromName() string {
	prefix := "mikyu_queue_"
	if d.Owner == OwnerServer {
		prefix = "mikyu_server_"
	}
	switch d.Type {
	case TypeCounter:
		return prefix + d.Name + "_total"
	case TypeHistogram:
		return prefix + d.Name + "_seconds"
	}
	if d.Unit == UnitNanos {
		return prefix + d.Name + "_seconds"
	}
	switch d.Type {
	default:
		return prefix + d.Name
	}
}

// Table is every instrument a Mikyu node records, in exposition order.
var Table = []Def{
	// Every queue: the storage engine under both kinds.
	{Name: "records_in", Type: TypeCounter, Owner: OwnerQueue, Help: "Records appended, including a task queue's own bookkeeping records."},
	{Name: "records_out", Type: TypeCounter, Owner: OwnerQueue, Help: "Records read."},
	{Name: "bytes_in", Type: TypeCounter, Unit: UnitBytes, Owner: OwnerQueue, Help: "Payload bytes appended."},
	{Name: "bytes_out", Type: TypeCounter, Unit: UnitBytes, Owner: OwnerQueue, Help: "Payload bytes read."},
	{Name: "segment_rolls", Type: TypeCounter, Owner: OwnerQueue, Help: "Active segments sealed and replaced."},
	{Name: "segments_deleted", Type: TypeCounter, Owner: OwnerQueue, Help: "Closed segments retention or truncation deleted."},
	{Name: "retention_pinned", Type: TypeGauge, Owner: OwnerQueue, Sparse: true, Help: "Records retention would delete that a consumer group or unsettled task still holds, as of the last reconcile."},
	{Name: "bytes_deleted", Type: TypeCounter, Unit: UnitBytes, Owner: OwnerQueue, Help: "Bytes retention or truncation reclaimed by deleting segments."},
	{Name: "cache_hits", Type: TypeCounter, Owner: OwnerQueue, Help: "Reads served from the ring cache."},
	{Name: "cache_misses", Type: TypeCounter, Owner: OwnerQueue, Help: "Reads that went to a segment."},
	{Name: "wal_commits", Type: TypeCounter, Owner: OwnerQueue, Help: "Batches the WAL handed to its writer."},
	{Name: "wal_bytes", Type: TypeCounter, Unit: UnitBytes, Owner: OwnerQueue, Help: "Bytes accepted into the WAL."},
	{Name: "wal_block_events", Type: TypeCounter, Owner: OwnerQueue, Help: "Producers that waited for a WAL slot."},
	{Name: "faults", Type: TypeCounter, Owner: OwnerQueue, Sparse: true, Help: "Times the queue's driver failed to install."},
	{Name: "corrupt_reads", Type: TypeCounter, Owner: OwnerQueue, Sparse: true, Help: "Reads that found a record failing its checksum or decryption."},
	{Name: "torn_tails", Type: TypeCounter, Owner: OwnerQueue, Sparse: true, Help: "Segments whose recovery cut off a partial or corrupt tail record at open."},
	{Name: "open_duration", Type: TypeGauge, Unit: UnitNanos, Owner: OwnerQueue, Help: "How long the queue took to open and recover its segments."},
	{Name: "segments", Type: TypeGauge, Owner: OwnerQueue, Help: "Segments on disk."},
	{Name: "size_bytes", Type: TypeGauge, Unit: UnitBytes, Owner: OwnerQueue, Help: "Bytes written across the queue's segments."},
	{Name: "last_offset", Type: TypeGauge, Unit: UnitOffset, Owner: OwnerQueue, Help: "Next offset the queue assigns."},
	{Name: "min_offset", Type: TypeGauge, Unit: UnitOffset, Owner: OwnerQueue, Help: "Lowest offset still readable."},
	{Name: "in_flight_appends", Type: TypeGauge, Owner: OwnerQueue, Help: "Append calls in progress."},
	{Name: "in_flight_reads", Type: TypeGauge, Owner: OwnerQueue, Help: "Read calls in progress."},
	{Name: "wal_unflushed_bytes", Type: TypeGauge, Unit: UnitBytes, Owner: OwnerQueue, Help: "Bytes accepted into the WAL and not yet durable."},
	{Name: "wal_blocked_producers", Type: TypeGauge, Owner: OwnerQueue, Help: "Producers waiting for a WAL slot now."},
	{Name: "wal_slots_used", Type: TypeGauge, Owner: OwnerQueue, Help: "Async WAL batches admitted and not yet durable."},
	{Name: "wal_slots", Type: TypeGauge, Owner: OwnerQueue, Help: "Async WAL batches admitted at most; producers block past it."},
	{Name: "append_duration", Type: TypeHistogram, Unit: UnitSeconds, Owner: OwnerQueue, Help: "Append latency, from call to durable or published."},
	{Name: "read_duration", Type: TypeHistogram, Unit: UnitSeconds, Owner: OwnerQueue, Help: "Read latency."},
	{Name: "wal_commit_duration", Type: TypeHistogram, Unit: UnitSeconds, Owner: OwnerQueue, Help: "WAL batch latency, from submission to durable."},

	// Log queues.
	{Name: "offset_commits", Type: TypeCounter, Owner: OwnerLog, Help: "Consumer-group offsets committed."},
	{Name: "fetch_parks", Type: TypeCounter, Owner: OwnerLog, Help: "Fetches that parked waiting for data."},
	{Name: "parked_fetches", Type: TypeGauge, Owner: OwnerLog, Help: "Fetches parked waiting for data now."},
	{Name: "key_index", Type: TypeGauge, Owner: OwnerLog, Help: "Live keys in a compacted queue's key index."},
	{Name: "compacted_records", Type: TypeCounter, Owner: OwnerLog, Help: "Superseded records keyed compaction dropped."},
	{Name: "compacted_bytes", Type: TypeCounter, Unit: UnitBytes, Owner: OwnerLog, Help: "Bytes keyed compaction reclaimed by rewriting segments."},
	{Name: "compaction_duration", Type: TypeHistogram, Unit: UnitSeconds, Owner: OwnerLog, Help: "Time to rewrite one segment under keyed compaction."},

	// Task queues.
	{Name: "enqueues", Type: TypeCounter, Owner: OwnerTask, Help: "Tasks enqueued."},
	{Name: "dequeues", Type: TypeCounter, Owner: OwnerTask, Help: "Tasks delivered to a worker."},
	{Name: "acks", Type: TypeCounter, Owner: OwnerTask, Help: "Tasks acknowledged."},
	{Name: "nacks", Type: TypeCounter, Owner: OwnerTask, Help: "Tasks returned for retry."},
	{Name: "extends", Type: TypeCounter, Owner: OwnerTask, Help: "Leases extended."},
	{Name: "lease_expirations", Type: TypeCounter, Owner: OwnerTask, Help: "Leases that expired and redelivered their task."},
	{Name: "enqueue_rejections", Type: TypeCounter, Owner: OwnerTask, Help: "Enqueues refused because active tasks reached max_in_flight."},
	{Name: "dead_lettered", Type: TypeCounter, Owner: OwnerTask, Help: "Tasks moved to the dead-letter queue after their last attempt."},
	{Name: "dead_letters_dropped", Type: TypeCounter, Owner: OwnerTask, Help: "Dead letters discarded at max_dead_letters: data loss."},
	{Name: "dead_letter_acks", Type: TypeCounter, Owner: OwnerTask, Help: "Dead letters acknowledged."},
	{Name: "dequeue_parks", Type: TypeCounter, Owner: OwnerTask, Help: "Dequeues that parked waiting for a task."},
	{Name: "parked_dequeues", Type: TypeGauge, Owner: OwnerTask, Help: "Dequeues parked waiting for a task now."},
	{Name: "active", Type: TypeGauge, Owner: OwnerTask, Help: "Tasks not yet acknowledged, leased or waiting; max_in_flight bounds it."},
	{Name: "in_flight", Type: TypeGauge, Owner: OwnerTask, Help: "Tasks leased to a worker."},
	{Name: "ready", Type: TypeGauge, Owner: OwnerTask, Help: "Tasks due and waiting for a worker, as of the last collector tick."},
	{Name: "delayed", Type: TypeGauge, Owner: OwnerTask, Help: "Tasks waiting for a scheduled time or a retry backoff, as of the last collector tick."},
	{Name: "oldest_ready_age", Type: TypeGauge, Unit: UnitNanos, Owner: OwnerTask, Help: "How long the longest-waiting ready task has been due, as of the last collector tick."},
	{Name: "dead_letters", Type: TypeGauge, Owner: OwnerTask, Help: "Tasks in the dead-letter queue."},
	{Name: "checkpoint_lag", Type: TypeGauge, Owner: OwnerTask, Help: "Records a restart would replay past the last checkpoint."},
	{Name: "schedule_heap", Type: TypeGauge, Owner: OwnerTask, Debug: true, Help: "Scheduler heap entries, stale ones included."},
	{Name: "uncheckpointed", Type: TypeGauge, Owner: OwnerTask, Debug: true, Help: "Dead letters recorded since the last checkpoint."},
	{Name: "enqueue_duration", Type: TypeHistogram, Unit: UnitSeconds, Owner: OwnerTask, Help: "Enqueue latency."},
	{Name: "delivery_delay", Type: TypeHistogram, Unit: UnitSeconds, Owner: OwnerTask, Help: "Time from a task falling due to its delivery."},
	{Name: "hold_duration", Type: TypeHistogram, Unit: UnitSeconds, Owner: OwnerTask, Help: "Time a worker held a delivery before acking or nacking it."},

	// The wire server.
	{Name: ServerConnections, Type: TypeGauge, Owner: OwnerServer, Help: "Open client connections."},
	{Name: ServerConnectionsRejected, Type: TypeCounter, Owner: OwnerServer, Help: "Connections refused at the connection limit."},
	{Name: ServerAuthFailures, Type: TypeCounter, Owner: OwnerServer, Help: "Connections refused for a missing or bad credential."},
	{Name: ServerZeroCopyBytes, Type: TypeCounter, Unit: UnitBytes, Owner: OwnerServer, Help: "Payload bytes sent straight from segment files without a userland copy."},
	{Name: ServerOps, Type: TypeCounter, Owner: OwnerServer, Labels: []string{"op"}, Help: "Operations dispatched."},
	{Name: ServerOpErrors, Type: TypeCounter, Owner: OwnerServer, Labels: []string{"op", "code"}, Help: "Operations answered with a wire error."},
	{Name: ServerOpDuration, Type: TypeHistogram, Unit: UnitSeconds, Owner: OwnerServer, Labels: []string{"op"}, Help: "Server-side latency of operations that never long-polled."},
}

// Lookup returns the row for an instrument key, labeled or plain.
func Lookup(key string) (Def, bool) {
	name, _ := SplitLabeled(key)
	i := slices.IndexFunc(Table, func(d Def) bool { return d.Name == name })
	if i < 0 {
		return Def{}, false
	}
	return Table[i], true
}
