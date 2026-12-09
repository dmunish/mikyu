package engine

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dmunish/mikyu/internal/metrics"
	"github.com/dmunish/mikyu/internal/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEngineAppendCounters(t *testing.T) {
	dir := t.TempDir()
	reg := metrics.NewRegistry(metrics.Config{Histograms: true})
	mgr, err := OpenManager(dir, testConfig(), nil, reg)
	require.NoError(t, err)
	defer mgr.Close()

	storage, err := mgr.Create("q")
	require.NoError(t, err)

	ctx := t.Context()
	for range 100 {
		_, err := storage.Append(ctx, []byte("payload"))
		require.NoError(t, err)
	}

	scope := reg.Scope("q")
	assert.EqualValues(t, 100, scope.Counter("records_in").Load())
	assert.EqualValues(t, 700, scope.Counter("bytes_in").Load())
	assert.EqualValues(t, 100, scope.Histogram("append_duration", nil).Snapshot().Total)
}

func TestEngineReadCounters(t *testing.T) {
	dir := t.TempDir()
	reg := metrics.NewRegistry(metrics.Config{Histograms: true})
	mgr, err := OpenManager(dir, testConfig(), nil, reg)
	require.NoError(t, err)
	defer mgr.Close()

	storage, err := mgr.Create("q")
	require.NoError(t, err)

	ctx := t.Context()
	for i := range 100 {
		_, err := storage.Append(ctx, []byte("payload"))
		require.NoError(t, err)
		_, err = storage.Read(ctx, uint64(i))
		require.NoError(t, err)
	}

	scope := reg.Scope("q")
	assert.EqualValues(t, 100, scope.Counter("records_out").Load())
	assert.EqualValues(t, 700, scope.Counter("bytes_out").Load())
	assert.EqualValues(t, 100, scope.Histogram("read_duration", nil).Snapshot().Total)
}

func TestWALFlushCounter(t *testing.T) {
	dir := t.TempDir()
	reg := metrics.NewRegistry(metrics.Config{})
	cfg := testConfig()
	cfg.MaxFlushWait = time.Millisecond
	mgr, err := OpenManager(dir, cfg, nil, reg)
	require.NoError(t, err)
	defer mgr.Close()

	storage, err := mgr.Create("q")
	require.NoError(t, err)
	_, err = storage.Append(t.Context(), []byte("x"))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return reg.Scope("q").Counter("wal_commits").Load() > 0
	}, time.Second, time.Millisecond)
}

func TestManagerCollectShape(t *testing.T) {
	dir := t.TempDir()
	mgr, err := OpenManager(dir, testConfig(), nil)
	require.NoError(t, err)
	defer mgr.Close()

	a, err := mgr.Create("a")
	require.NoError(t, err)
	b, err := mgr.Create("b")
	require.NoError(t, err)
	ctx := t.Context()
	_, err = a.Append(ctx, []byte("hello"))
	require.NoError(t, err)
	_, err = b.Append(ctx, []byte("world"))
	require.NoError(t, err)

	var snap metrics.Snapshot
	mgr.Collect(ctx, &snap)
	require.Len(t, snap.Queues, 2)
	for _, qv := range snap.Queues {
		assert.Equal(t, "internal", qv.Kind)
		assert.EqualValues(t, 1, qv.Gauges[GaugeSegments])
		assert.Positive(t, qv.Gauges[GaugeSizeBytes])
		assert.EqualValues(t, 1, qv.Gauges[GaugeLastOffset])
		assert.Contains(t, []string{"ring", "iocp", "pool"}, qv.WALWriter)
	}
	assert.Equal(t, 2, snap.Storage.Queues)
	assert.EqualValues(t, 2, snap.Storage.Segments)
	assert.Positive(t, snap.Storage.SizeBytes)
	assert.Positive(t, snap.Storage.CacheLimit)
}

func TestCacheHitMissCounters(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig()
	cfg.Durability = spec.DurabilityAsync
	cfg.MaxFlushWait = time.Millisecond
	reg := metrics.NewRegistry(metrics.Config{})
	mgr, err := OpenManager(dir, cfg, nil, reg)
	require.NoError(t, err)
	defer mgr.Close()

	storage, err := mgr.Create("q")
	require.NoError(t, err)
	q := storage.(*Queue)
	ctx := t.Context()

	for range 10 {
		_, err := storage.Append(ctx, []byte("payload"))
		require.NoError(t, err)
	}

	_, err = storage.ReadBatch(ctx, 0, 10)
	require.NoError(t, err)
	require.EqualValues(t, 10, q.m.cacheHits.Load())
	require.Zero(t, q.m.cacheMisses.Load())

	// Wait for the async flusher to land the records, then drop the cache so
	// the same reads fall through to disk.
	require.Eventually(t, func() bool {
		q.w.mu.Lock()
		next := q.w.asyncNext
		q.w.mu.Unlock()
		return next >= 10
	}, time.Second, time.Millisecond)
	q.cache.SetMaxBytes(0)

	_, err = storage.ReadBatch(ctx, 0, 10)
	require.NoError(t, err)
	require.EqualValues(t, 10, q.m.cacheHits.Load())
	require.EqualValues(t, 10, q.m.cacheMisses.Load())
}

func TestInFlightAppends(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig()
	cfg.MaxFlushWait = time.Millisecond
	cfg.FlushLinger = 0
	reg := metrics.NewRegistry(metrics.Config{})
	mgr, err := OpenManager(dir, cfg, nil, reg)
	require.NoError(t, err)
	defer mgr.Close()

	storage, err := mgr.Create("q")
	require.NoError(t, err)
	q := storage.(*Queue)

	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 1)
	writerHook = func() {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}
	defer func() { writerHook = nil }()
	defer releaseAll()

	const n = 8
	var wg sync.WaitGroup
	wg.Add(n)
	for range n {
		go func() {
			defer wg.Done()
			if _, err := storage.Append(t.Context(), []byte("payload")); err != nil {
				t.Error(err)
			}
		}()
	}

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("WAL flush never reached the writer hook")
	}
	require.Eventually(t, func() bool {
		return q.m.inFlightApp.Load() == int64(n)
	}, 2*time.Second, time.Millisecond)

	releaseAll()
	wg.Wait()
	require.Eventually(t, func() bool {
		return q.m.inFlightApp.Load() == 0
	}, time.Second, time.Millisecond)
}

func TestInFlightAppendsResetOnError(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig()
	reg := metrics.NewRegistry(metrics.Config{})
	mgr, err := OpenManager(dir, cfg, nil, reg)
	require.NoError(t, err)
	defer mgr.Close()

	storage, err := mgr.Create("q")
	require.NoError(t, err)
	q := storage.(*Queue)

	_, err = storage.AppendBatch(t.Context(), [][]byte{[]byte("ok"), make([]byte, cfg.MaxPayload+1)})
	require.ErrorIs(t, err, ErrMessageTooLarge)
	require.Zero(t, q.m.inFlightApp.Load())
}

func TestWALBlockEvents(t *testing.T) {
	useBlockingWriter(t)
	reg := metrics.NewRegistry(metrics.Config{})
	cfg := testConfig()
	cfg.Durability = spec.DurabilityAsync
	cfg.MaxFlushBytes = 4096
	w := newWAL(&segment{}, cfg, 0, nil, reg.Scope("w"))
	scope := reg.Scope("w")

	fillSlots(t, w, &segment{})
	require.Zero(t, scope.Counter("wal_block_events").Load())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.pushAsync(ctx, asyncEntry{rec: []byte("y")}) }()

	require.Eventually(t, func() bool {
		return scope.Counter("wal_block_events").Load() == 1
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 1, scope.Gauge("wal_blocked_producers").Load())

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Eventually(t, func() bool {
		return scope.Gauge("wal_blocked_producers").Load() == 0
	}, time.Second, time.Millisecond)
}

func TestWALBlockedGaugeDecreases(t *testing.T) {
	useBlockingWriter(t)
	reg := metrics.NewRegistry(metrics.Config{})
	cfg := testConfig()
	cfg.Durability = spec.DurabilityAsync
	cfg.MaxFlushBytes = 4096
	w := newWAL(&segment{}, cfg, 0, nil, reg.Scope("w"))
	scope := reg.Scope("w")

	fillSlots(t, w, &segment{})
	ctx, cancel := context.WithCancel(t.Context())
	go func() { _ = w.pushAsync(ctx, asyncEntry{rec: []byte("y")}) }()
	require.Eventually(t, func() bool {
		return scope.Gauge("wal_blocked_producers").Load() == 1
	}, time.Second, time.Millisecond)
	cancel()
	require.Eventually(t, func() bool {
		return scope.Gauge("wal_blocked_producers").Load() == 0
	}, time.Second, time.Millisecond)
}

func TestWALBlockedCanceledContext(t *testing.T) {
	useBlockingWriter(t)
	reg := metrics.NewRegistry(metrics.Config{})
	cfg := testConfig()
	cfg.Durability = spec.DurabilityAsync
	cfg.MaxFlushBytes = 4096
	w := newWAL(&segment{}, cfg, 0, nil, reg.Scope("w"))
	scope := reg.Scope("w")

	fillSlots(t, w, &segment{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, w.pushAsync(ctx, asyncEntry{rec: []byte("y")}), context.Canceled)
	require.Zero(t, scope.Counter("wal_block_events").Load())
}

// TestWALSlotAndByteGauges: both paths count accepted bytes as unflushed, and the async path reports its slots.
func TestWALSlotAndByteGauges(t *testing.T) {
	useBlockingWriter(t)
	reg := metrics.NewRegistry(metrics.Config{})
	scope := reg.Scope("w")
	cfg := testConfig()
	cfg.Durability = spec.DurabilityAsync
	cfg.MaxFlushBytes = 8192
	w := newWAL(&segment{}, cfg, 0, nil, scope)
	require.EqualValues(t, cap(w.slots), scope.Gauge("wal_slots").Load())

	_, _, err := w.pushBatch([][]byte{make([]byte, 512)}, []int64{0})
	require.NoError(t, err)
	require.EqualValues(t, 512, scope.Gauge("wal_unflushed_bytes").Load())

	fillSlots(t, w, &segment{})
	require.EqualValues(t, cap(w.slots), scope.Gauge("wal_slots_used").Load())
	require.EqualValues(t, 512+cap(w.slots), scope.Gauge("wal_unflushed_bytes").Load())
	require.EqualValues(t, 512+cap(w.slots), scope.Counter("wal_bytes").Load())
}

// TestStorageSnapshotShape: on either durability path every accepted WAL byte becomes durable, leaving nothing unflushed.
func TestStorageSnapshotShape(t *testing.T) {
	for _, durability := range []spec.Durability{spec.DurabilitySync, spec.DurabilityAsync} {
		t.Run(string(durability), func(t *testing.T) {
			cfg := testConfig()
			cfg.Durability = durability
			cfg.MaxFlushWait = time.Millisecond
			mgr, err := OpenManager(t.TempDir(), cfg, nil, metrics.NewRegistry(metrics.Config{}))
			require.NoError(t, err)
			defer mgr.Close()

			storage, err := mgr.Create("q")
			require.NoError(t, err)
			ctx := t.Context()
			for range 10 {
				_, err := storage.Append(ctx, []byte("payload"))
				require.NoError(t, err)
			}
			_, err = storage.Read(ctx, 0)
			require.NoError(t, err)

			var st metrics.StorageView
			require.Eventually(t, func() bool {
				var snap metrics.Snapshot
				mgr.Collect(ctx, &snap)
				st = snap.Storage
				return st.UnflushedBytes == 0 && st.WALBytes > 0
			}, time.Second, time.Millisecond)
			require.Equal(t, 1, st.Queues)
			require.Positive(t, st.Segments)
			require.Positive(t, st.SizeBytes)
			require.Positive(t, st.CacheLimit)
			require.GreaterOrEqual(t, st.OffsetStoreBytes, int64(0))
		})
	}
}

func TestFetchParkEvents(t *testing.T) {
	dir := t.TempDir()
	reg := metrics.NewRegistry(metrics.Config{})
	mgr, err := OpenManager(dir, testConfig(), nil, reg)
	require.NoError(t, err)
	defer mgr.Close()

	storage, err := mgr.Create("q")
	require.NoError(t, err)
	ctx := t.Context()

	done := make(chan error, 1)
	go func() {
		_, err := storage.Fetch(ctx, 0, 10, 200*time.Millisecond)
		done <- err
	}()

	require.Eventually(t, func() bool {
		return reg.Scope("q").Counter("fetch_parks").Load() == 1
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 1, reg.Scope("q").Gauge("parked_fetches").Load())

	require.ErrorIs(t, <-done, ErrNoData)
	require.Eventually(t, func() bool {
		return reg.Scope("q").Gauge("parked_fetches").Load() == 0
	}, time.Second, time.Millisecond)
}

func BenchmarkQueueAppendWithMetrics(b *testing.B)    { benchmarkQueueAppend(b, true) }
func BenchmarkQueueAppendWithoutMetrics(b *testing.B) { benchmarkQueueAppend(b, false) }

func benchmarkQueueAppend(b *testing.B, withMetrics bool) {
	dir := b.TempDir()
	cfg := testConfig()
	cfg.MaxFlushWait = time.Millisecond
	var (
		mgr *Manager
		err error
	)
	if withMetrics {
		mgr, err = OpenManager(dir, cfg, nil, metrics.NewRegistry(metrics.Config{}))
	} else {
		mgr, err = OpenManager(dir, cfg, nil)
	}
	require.NoError(b, err)
	defer mgr.Close()

	storage, err := mgr.Create("bench")
	require.NoError(b, err)
	payload := []byte("payload")
	ctx := b.Context()
	for b.Loop() {
		if _, err := storage.Append(ctx, payload); err != nil {
			b.Fatal(err)
		}
	}
}

// TestGroupTimeLag: a group's time lag is the age of the record at its committed offset, and 0 once caught up.
func TestGroupTimeLag(t *testing.T) {
	mgr, err := OpenManager(t.TempDir(), testConfig(), nil)
	require.NoError(t, err)
	defer mgr.Close()
	storage, err := mgr.Create("q")
	require.NoError(t, err)
	ctx := t.Context()
	for range 3 {
		_, err := storage.Append(ctx, []byte("payload"))
		require.NoError(t, err)
	}
	require.NoError(t, storage.CommitOffset(ctx, "behind", 1))
	require.NoError(t, storage.CommitOffset(ctx, "current", 3))
	rec, err := storage.Read(ctx, 1)
	require.NoError(t, err)

	least := time.Since(rec.Timestamp)
	var snap metrics.Snapshot
	mgr.Collect(ctx, &snap)
	most := time.Since(rec.Timestamp)

	require.Len(t, snap.Queues, 1)
	groups := snap.Queues[0].Groups
	require.Len(t, groups, 2)
	assert.Equal(t, "behind", groups[0].Name)
	assert.EqualValues(t, 2, groups[0].Lag)
	assert.GreaterOrEqual(t, groups[0].TimeLag, least)
	assert.LessOrEqual(t, groups[0].TimeLag, most)
	assert.Zero(t, groups[1].TimeLag, "a caught-up group has no time lag")
}

// TestCorruptionCounters: a record that fails its checksum counts once per read
// that finds it, and a reopen that cuts off a corrupt tail counts a torn tail.
func TestCorruptionCounters(t *testing.T) {
	dir := t.TempDir()
	open := func() (*Manager, *metrics.Scope) {
		reg := metrics.NewRegistry(metrics.Config{})
		mgr, err := OpenManager(dir, testConfig(), nil, reg)
		require.NoError(t, err)
		return mgr, reg.Scope("q")
	}
	mgr, _ := open()
	storage, err := mgr.Create("q")
	require.NoError(t, err)
	for _, p := range []string{"first", "second"} {
		_, err := storage.Append(t.Context(), []byte(p))
		require.NoError(t, err)
	}
	require.NoError(t, mgr.Close())

	logPath := filepath.Join(dir, "q", fmt.Sprintf("%020d.log", 0))
	data, err := os.ReadFile(logPath)
	require.NoError(t, err)
	at := bytes.LastIndex(data, []byte("second"))
	require.Positive(t, at)
	data[at] ^= 0xFF
	require.NoError(t, os.WriteFile(logPath, data, 0o644))

	mgr, scope := open()
	storage, err = mgr.Get("q")
	require.NoError(t, err)
	assert.Positive(t, scope.Gauge("open_duration").Load())
	assert.Zero(t, scope.Counter("torn_tails").Load(), "a valid index loads without walking the log")
	_, err = storage.Read(t.Context(), 1)
	require.ErrorIs(t, err, ErrCorruptRecord)
	recs, err := storage.ReadBatch(t.Context(), 0, 2)
	require.NoError(t, err)
	assert.Len(t, recs, 1, "a batch stops at the corrupt record")
	assert.EqualValues(t, 2, scope.Counter("corrupt_reads").Load())
	require.NoError(t, mgr.Close())

	idxPath := filepath.Join(dir, "q", fmt.Sprintf("%020d.idx", 0))
	require.NoError(t, os.WriteFile(idxPath, []byte{1, 2, 3}, 0o644))
	mgr, scope = open()
	defer mgr.Close()
	storage, err = mgr.Get("q")
	require.NoError(t, err)
	assert.EqualValues(t, 1, scope.Counter("torn_tails").Load(), "the rebuild cut off the corrupt record")
	assert.EqualValues(t, 1, storage.LastOffset())
}

// TestRetentionAndCompactionCounters: deleting segments and compacting them each count their work.
func TestRetentionAndCompactionCounters(t *testing.T) {
	ctx := t.Context()
	open := func(t *testing.T, compaction spec.Compaction) (*Queue, *metrics.Scope) {
		dir := t.TempDir()
		store, err := openOffsetStore(dir)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		cfg := testConfig()
		cfg.MaxSegment = 256
		cfg.Durability = spec.DurabilityAsync
		cfg.Compaction = compaction
		scope := metrics.NewRegistry(metrics.Config{Histograms: true}).Scope("q")
		q, err := openQueue(dir, "q", cfg, store, scope)
		require.NoError(t, err)
		t.Cleanup(func() { _ = q.Close() })
		return q, scope
	}

	t.Run("retention", func(t *testing.T) {
		q, scope := open(t, spec.CompactionNone)
		for range 20 {
			_, err := q.Append(ctx, []byte("hello-compact-world-1234567890"))
			require.NoError(t, err)
		}
		before := len(q.Segments())
		reclaimed, err := q.TruncateBefore(ctx, 10)
		require.NoError(t, err)
		assert.EqualValues(t, before-len(q.Segments()), scope.Counter("segments_deleted").Load())
		assert.Equal(t, reclaimed, scope.Counter("bytes_deleted").Load())
		assert.Positive(t, reclaimed)
	})

	t.Run("compaction", func(t *testing.T) {
		q, scope := open(t, spec.CompactionKeys)
		for i := range 3 {
			_, err := q.Append(ctx, bytes.Repeat([]byte{byte('v' + i)}, 100), WithGroup([]byte("k")))
			require.NoError(t, err)
		}
		// The roll before the third append compacts the first segment, whose version
		// the second one superseded; the second is still the newest at that point.
		assert.EqualValues(t, 1, scope.Counter("compacted_records").Load())
		assert.Positive(t, scope.Counter("compacted_bytes").Load())
		assert.EqualValues(t, 1, scope.Histogram("compaction_duration", nil).Snapshot().Total, "one rewrite per segment that dropped a record")
	})
}
