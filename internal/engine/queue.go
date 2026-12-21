package engine

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dmunish/mikyu/internal/metrics"
)

const (
	minSegmentPrealloc = 8 * 1024 * 1024   // 8 MB floor
	maxSegmentPrealloc = 256 * 1024 * 1024 // 256 MB ceiling
	fastFillThreshold  = 10 * time.Second  // Double allocation if filled under 10s
	slowFillThreshold  = 5 * time.Minute   // Halve allocation if filling took longer than 5m
)

const (
	resPending = iota
	resCommitted
	resAborted
)

// reservation holds one async batch's place in the queue's FIFO of outstanding segment-space reservations.
type reservation struct {
	seg        *segment
	startPos   int64
	totalLen   int64
	lastOffset uint64
	state      int
}

// Queue implements Storage using a write‑ahead log and memory‑mapped segments.
type Queue struct {
	name              string
	dir               string
	cfg               Config   // create-only, never written after open, read without the lock; tunable fields are zero
	tune              tunables // mutable parameters ApplyConfig changes; guarded by mu
	active            *segment
	segments          []*segment
	nextOffset        uint64
	minOffset         uint64
	publishedOffset   uint64
	w                 *wal
	offsets           *OffsetStore
	cache             *ringCache
	nextPreallocBytes int64
	reservedPos       int64
	reservations      []*reservation
	hasReader         atomic.Bool
	sealErr           atomic.Pointer[error] // first failed background seal fsync
	cacheGated        bool
	closed            bool
	notify            chan struct{}
	keyIndex          map[string]uint64
	cipher            *queueCipher
	m                 *queueMetrics
	scope             *metrics.Scope
	mu                sync.RWMutex
}

// compile‑time assertion that Queue satisfies Storage.
var _ Storage = (*Queue)(nil)

// openQueue opens (or creates) the queue directory name under parentDir.
// The directory is created through an os.Root scoped to parentDir, so a
// hostile name can never escape the data directory. The resulting Queue
// keeps parentDir/name only for read-only directory listing; all file
// creation, opening, and removal happen through os.Root handles. An optional
// instrumentation scope records queue operations; without one they are no-ops.
func openQueue(parentDir, name string, cfg Config, store *OffsetStore, scopes ...*metrics.Scope) (*Queue, error) {
	start := time.Now()
	parent, err := os.OpenRoot(parentDir)
	if err != nil {
		return nil, err
	}
	defer parent.Close()

	if err := parent.Mkdir(name, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, err
	}

	dir := filepath.Join(parentDir, name)
	if cfg.EncryptedStorage() {
		if err := EnsureDirectoryEncrypted(dir); err != nil {
			return nil, fmt.Errorf("failed to enable storage encryption for queue %q: %w", name, err)
		}
	}

	// Clamp initial pre-allocation size to the segment cap
	initialPrealloc := min(int64(minSegmentPrealloc), cfg.MaxSegment)

	scope := scopeOf(scopes)
	fixed, tune := cfg.split()
	q := &Queue{
		name:              name,
		dir:               dir,
		cfg:               fixed,
		tune:              tune,
		offsets:           store,
		cache:             newRingCache(cfg.MaxCache),
		nextPreallocBytes: initialPrealloc,
		cacheGated:        cfg.GateCache,
		notify:            make(chan struct{}),
		m:                 newQueueMetrics(scope),
		scope:             scope,
	}
	if err := q.loadSegments(); err != nil {
		return nil, err
	}
	if cfg.EncryptedPayloads() {
		cipher, err := openQueueCipher(parent, name, cfg.MasterKeys, q.nextOffset > 0)
		if err != nil {
			// The WAL from loadSegments is already running; nothing was
			// appended, so stopping it and closing the segments leaves
			// no resource behind.
			if q.w != nil {
				_ = q.w.stop()
			}
			for _, seg := range q.segments {
				_ = seg.Close()
			}
			return nil, err
		}
		q.cipher = cipher
	}
	if cfg.KeyedCompaction() {
		if err := q.buildKeyIndex(); err != nil {
			return nil, err
		}
	}
	q.m.openDuration.Set(int64(time.Since(start)))
	return q, nil
}

func (q *Queue) locateSegment(offset uint64) (*segment, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.locateSegmentLocked(offset)
}

// locateSegmentLocked finds the segment holding offset. The caller must hold q.mu.
func (q *Queue) locateSegmentLocked(offset uint64) (*segment, error) {
	if offset < q.minOffset {
		return nil, ErrOffsetTruncated
	}

	if len(q.segments) == 0 || offset >= q.publishedOffset || offset < q.segments[0].baseOff {
		if offset < q.segments[0].baseOff {
			return nil, ErrOffsetTruncated
		}
		return nil, ErrOffsetNotFound
	}

	// O(log S) binary search across open segment base offsets
	idx, _ := slices.BinarySearchFunc(q.segments, offset, func(seg *segment, target uint64) int {
		if target < seg.baseOff {
			return 1
		}
		return -1
	})

	if idx > 0 {
		idx--
	}

	if idx < len(q.segments) {
		return q.segments[idx], nil
	}
	return nil, ErrOffsetNotFound
}

// loadSegments opens all existing segment files and initialises the WAL.
func (q *Queue) loadSegments() error {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		return err
	}

	var bases []uint64
	for _, e := range entries {
		var base uint64
		if !e.IsDir() && filepath.Ext(e.Name()) == ".log" {
			if _, err := fmt.Sscanf(e.Name(), "%020d.log", &base); err == nil {
				bases = append(bases, base)
			}
		}
	}
	slices.Sort(bases)

	if len(bases) == 0 {
		bases = []uint64{0}
	}

	var lastSegNextOffset uint64
	for i, base := range bases {
		seg, err := openSegment(q.dir, base, q.nextPreallocBytes)
		if err != nil {
			q.closeSegments()
			return err
		}
		rawEntries, torn, err := seg.recover()
		if err != nil {
			_ = seg.Close()
			q.closeSegments()
			return err
		}
		if torn {
			q.m.tornTails.Inc()
		}

		if i < len(bases)-1 {
			if err := seg.enableMMap(); err != nil {
				_ = seg.Close()
				q.closeSegments()
				return err
			}
		}

		// Calculate logical sequence high-water mark from baseOff + record count
		lastSegNextOffset = seg.baseOff + uint64(len(rawEntries))
		q.segments = append(q.segments, seg)
		q.active = seg
	}

	q.nextOffset = lastSegNextOffset
	q.publishedOffset = lastSegNextOffset
	if len(q.segments) > 0 {
		q.minOffset = q.segments[0].baseOff
	}
	q.w = newWAL(q.active, q.cfg.with(q.tune), q.nextOffset, q.scope)
	q.w.start()
	return nil
}

// broadcastLocked wakes every Fetch parked on the current notify channel.
func (q *Queue) broadcastLocked() {
	old := q.notify
	q.notify = make(chan struct{})
	close(old)
}

// reserveLocked reserves contiguous segment space and offsets for one async staged group without blocking.
func (q *Queue) reserveLocked(b *stagedBatch) *reservation {
	base := q.active.pos + q.reservedPos
	node := &reservation{seg: b.seg, startPos: base, totalLen: b.totalLen, lastOffset: b.offsets[len(b.offsets)-1]}
	q.reservations = append(q.reservations, node)
	q.reservedPos += b.totalLen
	b.positions = b.positions[:0]
	var cum int64
	for i := range b.recs {
		b.positions = append(b.positions, base+cum)
		cum += b.recLens[i]
	}
	return node
}

// commitReservationLocked marks a reservation delivered and publishes every reservation resolved at the front of the FIFO.
func (q *Queue) commitReservationLocked(node *reservation) {
	node.state = resCommitted
	q.drainReservationsLocked()
}

// abortReservationLocked marks a reservation failed; its offsets stay consumed but its space becomes a hole.
func (q *Queue) abortReservationLocked(node *reservation) {
	node.state = resAborted
	q.drainReservationsLocked()
}

// drainReservationsLocked resolves the committed-prefix frontier: segment end and published offset only ever advance over resolved reservations in order.
func (q *Queue) drainReservationsLocked() {
	for len(q.reservations) > 0 && q.reservations[0].state != resPending {
		node := q.reservations[0]
		q.reservations = q.reservations[1:]
		q.reservedPos -= node.totalLen
		if node.state != resCommitted {
			continue
		}
		if end := node.startPos + node.totalLen; end > node.seg.pos {
			node.seg.pos = end
		}
		if node.lastOffset+1 > q.publishedOffset {
			q.publishedOffset = node.lastOffset + 1
		}
	}
}

// hasPendingReservation reports whether any async batch is between its reserve and commit steps.
func (q *Queue) hasPendingReservation() bool {
	for _, node := range q.reservations {
		if node.state == resPending {
			return true
		}
	}
	return false
}

func (q *Queue) closeSegments() {
	for _, seg := range q.segments {
		_ = seg.Close()
	}
	q.segments = nil
}

// roll rotates to a new active segment.
func (q *Queue) roll() error {
	// A pending async reservation still owns space at the tail of the active
	// segment; its producer is between the reserve and commit steps, holding
	// no lock while it pushes onto the WAL channel. Wait for it to resolve
	// before sealing the segment, so no write lands on a closed file.
	for q.hasPendingReservation() {
		q.mu.Unlock()
		time.Sleep(time.Millisecond)
		q.mu.Lock()
		if q.closed {
			return ErrQueueClosed
		}
	}
	// Waiting released the lock, so a concurrent producer may have rolled in the
	// meantime. Roll only a segment that can no longer hold a full record, or
	// every producer at the boundary would seal a fresh segment behind the first.
	headroom := int64(minRecordSize) + q.cfg.MaxPayload
	if q.active.pos+q.reservedPos+headroom <= q.cfg.MaxSegment &&
		time.Since(q.active.createdAt) <= q.tune.MaxSegmentAge {
		return nil
	}

	if err := q.sealFailure(); err != nil {
		return err
	}
	// Every submitted write must land before the segment is truncated and
	// mapped; the fsync that makes it durable runs after the lock is free.
	if err := q.w.drain(); err != nil {
		return err
	}

	sealed := q.active
	if q.active != nil {
		fillDuration := time.Since(q.active.createdAt)

		maxCap := min(q.cfg.MaxSegment, maxSegmentPrealloc)
		minCap := min(int64(minSegmentPrealloc), q.cfg.MaxSegment)

		if fillDuration < fastFillThreshold {
			q.nextPreallocBytes *= 2
			if q.nextPreallocBytes > maxCap {
				q.nextPreallocBytes = maxCap
			}
		} else if fillDuration > slowFillThreshold {
			q.nextPreallocBytes /= 2
			if q.nextPreallocBytes < minCap {
				q.nextPreallocBytes = minCap
			}
		}

		// Truncate unwritten pre-allocated bytes before memory mapping
		if err := q.active.logFile.Truncate(q.active.pos); err != nil {
			return err
		}

		// Compaction unmaps, truncates, and remaps the sealed segment under the
		// lock, and Windows refuses a truncate while a section is mapped, so a
		// compacting queue maps here; every other queue maps in the background.
		if q.cfg.KeyedCompaction() {
			if err := q.active.enableMMap(); err != nil {
				return err
			}
		}
	}

	nextOff := q.nextOffset
	seg, err := openSegment(q.dir, nextOff, q.nextPreallocBytes)
	if err != nil {
		return err
	}

	q.active = seg
	q.segments = append(q.segments, seg)
	// Every segment before the new active is closed, including the one just
	// sealed; drop records superseded by newer appends of the same group.
	if err := q.compactClosedLocked(); err != nil {
		return err
	}
	q.m.segmentRolls.Inc()
	q.w = newWAL(seg, q.cfg.with(q.tune), q.nextOffset, q.scope)
	q.w.start()
	// Flushing a full segment takes as long as the disk needs for its dirty
	// pages, up to seconds under load, and mapping 256 MiB costs tens of
	// milliseconds more; holding q.mu for either stalls every producer.
	if sealed != nil {
		sealed.sealAsync(!q.cfg.KeyedCompaction(), q.recordSealFailure)
	}
	return nil
}

// recordSealFailure keeps the first background seal error for the next roll to report.
func (q *Queue) recordSealFailure(err error) {
	q.sealErr.CompareAndSwap(nil, &err)
}

// sealFailure reports a background seal fsync that failed, if any.
func (q *Queue) sealFailure() error {
	if p := q.sealErr.Load(); p != nil {
		return *p
	}
	return nil
}

func (q *Queue) MaxAppendPayloadBytes() int64 {
	limit := min(q.cfg.MaxPayload, q.cfg.MaxSegment-int64(minRecordSize))
	if q.cipher != nil {
		limit -= gcmOverhead
	}
	return max(0, limit)
}

// Close flushes the WAL and closes all segment resources.
func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}

	var firstErr error
	if q.w != nil {
		if err := q.w.stop(); err != nil {
			firstErr = err
		}
	}
	for _, seg := range q.segments {
		if err := seg.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	q.closed = true
	q.broadcastLocked()
	return firstErr
}

// ApplyConfig updates the mutable parameters of a live queue.
func (q *Queue) ApplyConfig(cfg Config) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	// Create-only fields of cfg are ignored: q.cfg is never written after open.
	q.tune = q.tune.merge(cfg)
	if cfg.MaxCache > 0 {
		q.cache.SetMaxBytes(cfg.MaxCache)
	}
	if q.w != nil {
		q.w.UpdateConfig(q.tune.MaxFlushBytes, q.tune.MaxFlushWait, q.tune.FlushLinger)
	}
}
