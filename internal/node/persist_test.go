package node

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dmunish/mikyu/internal/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// holdSaves replaces saveRegistryFn so every save signals entered and waits for release.
func holdSaves(t *testing.T) (entered <-chan struct{}, release func()) {
	t.Helper()
	in := make(chan struct{}, 16)
	gate := make(chan struct{})
	saveRegistryFn = func(dir string, r *registry) error {
		in <- struct{}{}
		<-gate
		return saveRegistry(dir, r)
	}
	var once sync.Once
	rel := func() { once.Do(func() { close(gate) }) }
	t.Cleanup(func() { rel(); saveRegistryFn = saveRegistry })
	return in, rel
}

func flushWait(d time.Duration) spec.Spec {
	return spec.Spec{Flush: spec.FlushSpec{MaxWait: new(spec.Duration(d))}}
}

func TestRegistrySaveDoesNotBlockLookups(t *testing.T) {
	n, release, err := Acquire(t.TempDir(), spec.Spec{})
	require.NoError(t, err)
	defer func() { _ = release() }()
	createLog(t, n, "q", spec.Spec{})

	entered, unblock := holdSaves(t)
	updated := make(chan error, 1)
	go func() { updated <- n.UpdateQueue(t.Context(), "q", flushWait(3*time.Millisecond)) }()
	<-entered

	looked := make(chan error, 1)
	go func() {
		if _, err := n.LogQueue("q"); err != nil {
			looked <- err
			return
		}
		d, err := n.DescribeQueue(t.Context(), "q")
		if err == nil && d.Spec.Flush.MaxWait != nil {
			err = errors.New("describe saw a spec that is not durable yet")
		}
		looked <- err
	}()
	select {
	case err := <-looked:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("lookup blocked behind an in-flight registry save")
	}
	select {
	case err := <-updated:
		t.Fatalf("UpdateQueue returned before its save finished: %v", err)
	default:
	}

	unblock()
	require.NoError(t, <-updated)
	d, err := n.DescribeQueue(t.Context(), "q")
	require.NoError(t, err)
	require.NotNil(t, d.Spec.Flush.MaxWait)
	assert.Equal(t, 3*time.Millisecond, time.Duration(*d.Spec.Flush.MaxWait))
}

func TestRegistrySaveFailureLeavesSpecUnchanged(t *testing.T) {
	n, release, err := Acquire(t.TempDir(), spec.Spec{})
	require.NoError(t, err)
	defer func() { _ = release() }()
	createLog(t, n, "q", spec.Spec{})

	boom := errors.New("disk on fire")
	saveRegistryFn = func(string, *registry) error { return boom }
	t.Cleanup(func() { saveRegistryFn = saveRegistry })
	require.ErrorIs(t, n.UpdateQueue(t.Context(), "q", flushWait(3*time.Millisecond)), boom)

	d, err := n.DescribeQueue(t.Context(), "q")
	require.NoError(t, err)
	assert.Nil(t, d.Spec.Flush.MaxWait)
}

func TestConcurrentUpdatesLeaveDiskEqualToMemory(t *testing.T) {
	dir := t.TempDir()
	n, release, err := Acquire(dir, spec.Spec{})
	require.NoError(t, err)
	defer func() { _ = release() }()
	createLog(t, n, "a", spec.Spec{})
	createLog(t, n, "b", spec.Spec{})

	var wg sync.WaitGroup
	for i := range 32 {
		name := "a"
		if i%2 == 1 {
			name = "b"
		}
		wg.Go(func() {
			assert.NoError(t, n.UpdateQueue(t.Context(), name, flushWait(time.Duration(i+1)*time.Millisecond)))
		})
	}
	wg.Wait()

	n.mu.RLock()
	mem := n.registry.Queues
	n.mu.RUnlock()
	disk, err := loadRegistry(dir)
	require.NoError(t, err)
	assert.Equal(t, mem, disk.Queues)
	for _, name := range []string{"a", "b"} {
		d, err := n.DescribeQueue(t.Context(), name)
		require.NoError(t, err)
		require.NotNil(t, d.Spec.Flush.MaxWait, name)
	}
}

// TestFirstArchiveRacingUpdateDoesNotDeadlock holds UpdateQueue's save while the task queue's first Archive creates its archive log.
func TestFirstArchiveRacingUpdateDoesNotDeadlock(t *testing.T) {
	n, release, err := Acquire(t.TempDir(), spec.Spec{})
	require.NoError(t, err)
	defer func() { _ = release() }()
	createTask(t, n, "jobs", spec.Spec{})
	q, err := n.TaskQueue("jobs")
	require.NoError(t, err)
	ctx := t.Context()
	_, err = q.Enqueue(ctx, []byte("data"))
	require.NoError(t, err)
	leased, err := q.Dequeue(ctx)
	require.NoError(t, err)

	entered, unblock := holdSaves(t)
	updated := make(chan error, 1)
	go func() { updated <- n.UpdateQueue(ctx, "jobs", flushWait(3*time.Millisecond)) }()
	<-entered

	archived := make(chan error, 1)
	go func() { archived <- q.Archive(ctx, leased) }()
	// Give Archive time to reach the archive-log create behind the held save.
	time.Sleep(100 * time.Millisecond)
	unblock()

	for _, ch := range []chan error{updated, archived} {
		select {
		case err := <-ch:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("deadlock: Archive holds the task queue lock while UpdateQueue holds persistMu")
		}
	}
	_, err = n.LogQueue("jobs-archive")
	require.NoError(t, err)
}

// TestConcurrentFirstArchivesShareOneArchiveLog archives two tasks at once before the archive log exists.
func TestConcurrentFirstArchivesShareOneArchiveLog(t *testing.T) {
	n, release, err := Acquire(t.TempDir(), spec.Spec{})
	require.NoError(t, err)
	defer func() { _ = release() }()
	createTask(t, n, "jobs", spec.Spec{})
	q, err := n.TaskQueue("jobs")
	require.NoError(t, err)
	ctx := t.Context()
	const tasks = 8
	for range tasks {
		_, err = q.Enqueue(ctx, []byte("data"))
		require.NoError(t, err)
	}
	var wg sync.WaitGroup
	for range tasks {
		leased, err := q.Dequeue(ctx)
		require.NoError(t, err)
		wg.Go(func() { assert.NoError(t, q.Archive(ctx, leased)) })
	}
	wg.Wait()
	lq, err := n.LogQueue("jobs-archive")
	require.NoError(t, err)
	last, err := lq.LastOffset(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(tasks), last)
}
