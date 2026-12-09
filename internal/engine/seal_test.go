package engine

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// holdSeals makes every seal fsync wait for release and fail with err.
func holdSeals(t *testing.T, err error) (started <-chan struct{}, release func()) {
	t.Helper()
	start := make(chan struct{}, 16)
	gate := make(chan struct{})
	prev := sealSync
	sealSync = func(*os.File) error {
		start <- struct{}{}
		<-gate
		return err
	}
	t.Cleanup(func() { sealSync = prev })
	return start, func() { close(gate) }
}

func rollFull(t *testing.T, q *Queue) error {
	t.Helper()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.active.pos = q.cfg.MaxSegment - 1
	return q.roll()
}

func TestRollDoesNotHoldTheLockForTheSealFsync(t *testing.T) {
	started, release := holdSeals(t, nil)
	dir := t.TempDir()
	store, err := openOffsetStore(dir)
	require.NoError(t, err)
	defer store.Close()

	q, err := openQueue(dir, "seal-async", testConfig(), store, nil)
	require.NoError(t, err)

	require.NoError(t, rollFull(t, q))
	<-started

	done := make(chan error, 1)
	go func() {
		_, err := q.Append(t.Context(), []byte("after the roll"))
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("append blocked behind the sealed segment's fsync")
	}

	closed := make(chan error, 1)
	go func() { closed <- q.Close() }()
	select {
	case <-closed:
		t.Fatal("Close returned before the seal fsync finished")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	require.NoError(t, <-closed)
}

func TestSealFailureSurfacesOnTheNextRollAndClose(t *testing.T) {
	boom := errors.New("seal fsync failed")
	started, release := holdSeals(t, boom)
	release()
	dir := t.TempDir()
	store, err := openOffsetStore(dir)
	require.NoError(t, err)
	defer store.Close()

	q, err := openQueue(dir, "seal-fails", testConfig(), store, nil)
	require.NoError(t, err)

	require.NoError(t, rollFull(t, q))
	<-started
	require.ErrorIs(t, q.segments[0].waitSealed(), boom)
	require.ErrorIs(t, rollFull(t, q), boom)
	require.ErrorIs(t, q.Close(), boom)
}
