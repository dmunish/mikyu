package engine

import (
	"context"
	"encoding/binary"
	"time"

	"github.com/dmunish/mikyu/internal/iow"
	"github.com/dmunish/mikyu/internal/metrics"
)

// Gauge names the engine publishes for every live queue.
const (
	GaugeSegments   = "segments"
	GaugeSizeBytes  = "size_bytes"
	GaugeLastOffset = "last_offset"
	GaugeMinOffset  = "min_offset"
	GaugeKeyIndex   = "key_index"
)

// queueMetrics caches a queue's instruments so hot paths avoid map lookups.
type queueMetrics struct {
	recordsIn     *metrics.Counter
	recordsOut    *metrics.Counter
	bytesIn       *metrics.Counter
	bytesOut      *metrics.Counter
	segmentRolls  *metrics.Counter
	offsetCommits *metrics.Counter
	cacheHits     *metrics.Counter
	cacheMisses   *metrics.Counter
	fetchParks    *metrics.Counter
	corruptReads  *metrics.Counter
	tornTails     *metrics.Counter
	openDuration  *metrics.Gauge

	segmentsDeleted  *metrics.Counter
	bytesDeleted     *metrics.Counter
	compactedRecords *metrics.Counter
	compactedBytes   *metrics.Counter
	compactionDur    *metrics.Histogram
	appendDur     *metrics.Histogram
	readDur       *metrics.Histogram
	inFlightApp   *metrics.Gauge
	inFlightRead  *metrics.Gauge
	parkedFetches *metrics.Gauge
}

func newQueueMetrics(scope *metrics.Scope) *queueMetrics {
	return &queueMetrics{
		recordsIn:     scope.Counter("records_in"),
		recordsOut:    scope.Counter("records_out"),
		bytesIn:       scope.Counter("bytes_in"),
		bytesOut:      scope.Counter("bytes_out"),
		segmentRolls:  scope.Counter("segment_rolls"),
		offsetCommits: scope.Counter("offset_commits"),
		cacheHits:     scope.Counter("cache_hits"),
		cacheMisses:   scope.Counter("cache_misses"),
		fetchParks:    scope.Counter("fetch_parks"),
		corruptReads:  scope.Counter("corrupt_reads"),
		tornTails:     scope.Counter("torn_tails"),
		openDuration:  scope.Gauge("open_duration"),

		segmentsDeleted:  scope.Counter("segments_deleted"),
		bytesDeleted:     scope.Counter("bytes_deleted"),
		compactedRecords: scope.Counter("compacted_records"),
		compactedBytes:   scope.Counter("compacted_bytes"),
		compactionDur:    scope.Histogram("compaction_duration", metrics.DurationBounds),
		appendDur:     scope.Histogram("append_duration", metrics.DurationBounds),
		readDur:       scope.Histogram("read_duration", metrics.DurationBounds),
		inFlightApp:   scope.Gauge("in_flight_appends"),
		inFlightRead:  scope.Gauge("in_flight_reads"),
		parkedFetches: scope.Gauge("parked_fetches"),
	}
}

// walMetrics caches the instruments the WAL updates off the queue's hot path.
type walMetrics struct {
	commits          *metrics.Counter
	commitDur        *metrics.Histogram
	bytes            *metrics.Counter
	unflushed        *metrics.Gauge
	blockEvents      *metrics.Counter
	blockedProducers *metrics.Gauge
	slotsUsed        *metrics.Gauge
	slots            *metrics.Gauge
}

func newWALMetrics(scope *metrics.Scope) *walMetrics {
	return &walMetrics{
		commits:          scope.Counter("wal_commits"),
		commitDur:        scope.Histogram("wal_commit_duration", metrics.DurationBounds),
		bytes:            scope.Counter("wal_bytes"),
		unflushed:        scope.Gauge("wal_unflushed_bytes"),
		blockEvents:      scope.Counter("wal_block_events"),
		blockedProducers: scope.Gauge("wal_blocked_producers"),
		slotsUsed:        scope.Gauge("wal_slots_used"),
		slots:            scope.Gauge("wal_slots"),
	}
}

// accept counts bytes entering the WAL, which stay unflushed until a batch makes them durable.
func (m *walMetrics) accept(n int64) {
	m.bytes.Add(n)
	m.unflushed.Add(n)
}

// durable retires bytes a completed batch made durable.
func (m *walMetrics) durable(n int64) { m.unflushed.Add(-n) }

// scopeOf returns the first non-nil optional scope, or nil.
func scopeOf(scopes []*metrics.Scope) *metrics.Scope {
	for _, s := range scopes {
		if s != nil {
			return s
		}
	}
	return nil
}

// Collect walks every live queue and fills its views plus the storage aggregate.
func (m *Manager) Collect(_ context.Context, dst *metrics.Snapshot) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, q := range m.queues {
		q.mu.RLock()
		qv := q.queueViewLocked()
		cacheBytes, cacheLimit := q.cache.stats()
		q.mu.RUnlock()

		dst.Queues = append(dst.Queues, qv)
		dst.Storage.Queues++
		dst.Storage.CacheBytes += cacheBytes
		dst.Storage.CacheLimit += cacheLimit
		dst.Storage.Segments += qv.Gauges[GaugeSegments]
		dst.Storage.SizeBytes += qv.Gauges[GaugeSizeBytes]
		dst.Storage.CacheHits += q.m.cacheHits.Load()
		dst.Storage.CacheMisses += q.m.cacheMisses.Load()
		if q.w != nil {
			dst.Storage.WALBytes += q.w.m.bytes.Load()
			dst.Storage.UnflushedBytes += q.w.m.unflushed.Load()
		}
	}
	if m.offsets != nil {
		dst.Storage.OffsetStoreBytes += m.offsets.Size()
	}
}

// queueViewLocked builds one queue's source readings: storage gauges and consumer groups. The caller must hold q.mu.
func (q *Queue) queueViewLocked() metrics.QueueView {
	qv := metrics.QueueView{
		Name: q.name,
		Kind: "internal",
		Gauges: map[string]int64{
			GaugeSegments:   int64(len(q.segments)),
			GaugeSizeBytes:  q.onDiskSizeLocked(),
			GaugeLastOffset: int64(q.nextOffset),
			GaugeMinOffset:  int64(q.minOffset),
		},
	}
	if q.cfg.KeyedCompaction() {
		qv.Gauges[GaugeKeyIndex] = int64(len(q.keyIndex))
	}
	if q.w != nil {
		qv.WALWriter = iow.Kind(q.w.writer)
	}
	if q.offsets != nil {
		qv.Groups = q.offsets.Groups(q.name)
		now := time.Now()
		for i := range qv.Groups {
			g := &qv.Groups[i]
			if q.publishedOffset > g.Committed {
				g.Lag = q.publishedOffset - g.Committed
				g.TimeLag = q.timeLagLocked(g.Committed, now)
			}
		}
	}
	return qv
}

// timeLagLocked is the age of the oldest record a group has not committed: the
// record at its committed offset, or the oldest retained one when retention has
// passed it. It is 0 when that record cannot be read. The caller must hold q.mu.
func (q *Queue) timeLagLocked(committed uint64, now time.Time) time.Duration {
	off := max(committed, q.minOffset)
	seg, err := q.locateSegmentLocked(off)
	if err != nil {
		return 0
	}
	pos, _, err := seg.readIndexEntry(off)
	if err != nil {
		return 0
	}
	var ts [8]byte
	if !seg.readBytes(ts[:], pos+offTS) {
		return 0
	}
	return max(0, now.Sub(time.Unix(0, int64(binary.BigEndian.Uint64(ts[:])))))
}

// onDiskSizeLocked sums the written bytes of every open segment. The caller
// must hold q.mu.
func (q *Queue) onDiskSizeLocked() int64 {
	var total int64
	for _, seg := range q.segments {
		total += seg.pos
	}
	return total
}

// recordAppend updates the append counters and latency histogram.
func (q *Queue) recordAppend(batch int, bytes int64, start time.Time) {
	q.m.recordsIn.Add(int64(batch))
	q.m.bytesIn.Add(bytes)
	q.m.appendDur.Observe(time.Since(start).Seconds())
}

// recordRead updates the read counters and latency histogram.
func (q *Queue) recordRead(batch int, bytes int64, start time.Time) {
	q.m.recordsOut.Add(int64(batch))
	q.m.bytesOut.Add(bytes)
	q.m.readDur.Observe(time.Since(start).Seconds())
}
