package result

import "math"

// Column identifies one measured column of series.csv; the order of the constants is the CSV order.
type Column int

const (
	ColOfferedRate Column = iota
	ColSendBacklog
	ColProduceRate
	ColProduceSamples
	ColProduceP50
	ColProduceP99
	ColProduceMax
	ColProduceServiceP99
	ColConsumeRate
	ColConsumeSamples
	ColConsumeP50
	ColConsumeP99
	ColE2EP50
	ColE2EP99
	ColQueueBacklog
	ColStoredBytes
	ColCacheHitRatio
	ColWALCommitRate
	ColWALCommitRecords
	ColWALCommitP99
	ColWALBlockRate
	ColWALUnflushed
	ColBrokerCPU
	ColBrokerGCCPU
	ColBrokerMem
	ColClientCPU
	ColCfgMaxFlushWait
	ColCfgMaxFlushBytes
	ColCfgMaxCache

	numColumns
)

// Unit is what a column's numbers count; it decides how the column is written and labelled.
type Unit string

const (
	UnitPerSec Unit = "/s"
	UnitCount  Unit = "count"
	UnitNanos  Unit = "ns"
	UnitBytes  Unit = "bytes"
	UnitRatio  Unit = "ratio"
	UnitCores  Unit = "cores"
)

// integral reports whether the unit is a whole number on disk.
func (u Unit) integral() bool { return u == UnitCount || u == UnitNanos || u == UnitBytes }

// ColumnSpec is one row of the series table: the column's CSV key, unit, and meaning.
type ColumnSpec struct {
	Key  string
	Unit Unit
	Doc  string
}

// Columns is the series table, indexed by Column; the header, reader, writer, and plot names derive from it.
var Columns = [numColumns]ColumnSpec{
	ColOfferedRate:       {"offered_msgs_per_sec", UnitPerSec, "Messages per second the schedule asked for (open-loop runs)"},
	ColSendBacklog:       {"send_backlog_msgs", UnitCount, "Messages due to be sent that no worker has started (open-loop runs)"},
	ColProduceRate:       {"produce_msgs_per_sec", UnitPerSec, "Messages appended or enqueued this second"},
	ColProduceSamples:    {"produce_samples", UnitCount, "Produce calls behind this second's produce percentiles"},
	ColProduceP50:        {"produce_p50_ns", UnitNanos, "Median produce latency from the intended send time"},
	ColProduceP99:        {"produce_p99_ns", UnitNanos, "99th percentile produce latency from the intended send time"},
	ColProduceMax:        {"produce_max_ns", UnitNanos, "Largest produce latency from the intended send time"},
	ColProduceServiceP99: {"produce_service_p99_ns", UnitNanos, "99th percentile duration of the produce call itself"},
	ColConsumeRate:       {"consume_msgs_per_sec", UnitPerSec, "Messages read or dequeued this second"},
	ColConsumeSamples:    {"consume_samples", UnitCount, "Consume calls behind this second's consume percentiles"},
	ColConsumeP50:        {"consume_p50_ns", UnitNanos, "Median duration of a read call, or of a dequeue and its ack"},
	ColConsumeP99:        {"consume_p99_ns", UnitNanos, "99th percentile duration of a read call, or of a dequeue and its ack"},
	ColE2EP50:            {"e2e_p50_ns", UnitNanos, "Median age of a message when delivered (mix runs)"},
	ColE2EP99:            {"e2e_p99_ns", UnitNanos, "99th percentile age of a message when delivered (mix runs)"},
	ColQueueBacklog:      {"queue_backlog", UnitCount, "Messages written but not yet consumed (runs that consume)"},
	ColStoredBytes:       {"stored_bytes", UnitBytes, "Bytes the run's queues hold on disk"},
	ColCacheHitRatio:     {"cache_hit_ratio", UnitRatio, "Share of this second's reads served from the ring cache"},
	ColWALCommitRate:     {"wal_commits_per_sec", UnitPerSec, "WAL batches written this second (group commits)"},
	ColWALCommitRecords:  {"wal_commit_records", UnitCount, "Records per WAL batch this second"},
	ColWALCommitP99:      {"wal_commit_p99_ns", UnitNanos, "99th percentile write and sync time of a WAL batch this second"},
	ColWALBlockRate:      {"wal_block_events_per_sec", UnitPerSec, "Times producers waited for a free async WAL slot this second"},
	ColWALUnflushed:      {"wal_unflushed_bytes", UnitBytes, "Bytes accepted into the WAL and not yet durable"},
	ColBrokerCPU:         {"broker_cpu_cores", UnitCores, "CPU-seconds per second of the process running the engine; includes the load generator under embedded access"},
	ColBrokerGCCPU:       {"broker_gc_cpu_cores", UnitCores, "Of the broker's CPU, the runtime's estimate spent on garbage collection; it advances as each GC cycle ends"},
	ColBrokerMem:         {"broker_mem_bytes", UnitBytes, "Memory the broker's Go runtime holds from the OS; mapped segment pages are not counted"},
	ColClientCPU:         {"client_cpu_cores", UnitCores, "CPU-seconds per second of the bench process, when it is not the broker (daemon and remote access)"},
	ColCfgMaxFlushWait:   {"cfg_max_flush_wait_ns", UnitNanos, "max_flush_wait in effect"},
	ColCfgMaxFlushBytes:  {"cfg_max_flush_bytes", UnitBytes, "max_flush_bytes in effect"},
	ColCfgMaxCache:       {"cfg_max_cache", UnitBytes, "max_cache in effect"},
}

// Spec returns the column's table row.
func (c Column) Spec() ColumnSpec { return Columns[c] }

// LookupColumn finds a column by its CSV key.
func LookupColumn(key string) (Column, bool) {
	for c := range numColumns {
		if Columns[c].Key == key {
			return c, true
		}
	}
	return 0, false
}

// ColumnKeys lists every column key in CSV order.
func ColumnKeys() []string {
	keys := make([]string, numColumns)
	for c := range numColumns {
		keys[c] = Columns[c].Key
	}
	return keys
}

// SeriesRow is one per-second observation on the series clock; a column without a reading is absent.
type SeriesRow struct {
	T      float64
	Phase  string
	values [numColumns]float64
}

// NewRow returns a row at t with every column absent.
func NewRow(t float64, phase string) SeriesRow {
	row := SeriesRow{T: t, Phase: phase}
	for i := range row.values {
		row.values[i] = math.NaN()
	}
	return row
}

// Set records a reading; a non-finite value leaves the column absent.
func (r *SeriesRow) Set(c Column, v float64) {
	if math.IsInf(v, 0) {
		v = math.NaN()
	}
	r.values[c] = v
}

// Get returns a column's reading and whether the row carries one.
func (r SeriesRow) Get(c Column) (float64, bool) {
	v := r.values[c]
	return v, !math.IsNaN(v)
}

// Equal reports whether two rows carry the same time, phase, and readings, absent matching absent.
func (r SeriesRow) Equal(o SeriesRow) bool {
	if r.T != o.T || r.Phase != o.Phase {
		return false
	}
	for c := range numColumns {
		a, aok := r.Get(c)
		b, bok := o.Get(c)
		if aok != bok || (aok && a != b) {
			return false
		}
	}
	return true
}
