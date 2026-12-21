package engine

import (
	"os"
	"sync"
	"sync/atomic"
)

// writebackBytes is how far an async segment's written prefix may run ahead of its started writeback.
const writebackBytes = 8 << 20

// writeback keeps an async segment's dirty pages bounded by starting their
// writeback as completed batches pass each writebackBytes step, so the seal
// fsync at roll flushes one step instead of the whole segment. It is a hint:
// durability under async still comes from the seal and close fsyncs.
type writeback struct {
	file    *os.File
	end     atomic.Int64 // end of the furthest completed batch
	started atomic.Int64 // end of the range handed to the kernel
	kick    chan struct{}
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once // starts the goroutine at the first full step, or retires it unstarted at close
}

// newWriteback builds the tracker; its goroutine, which issues the calls off the completion path, starts with the first full step.
func newWriteback(f *os.File) *writeback {
	return &writeback{
		file: f,
		kick: make(chan struct{}, 1),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
}

// advance records a completed batch ending at end and wakes the writer once a step has accumulated.
func (b *writeback) advance(end int64) {
	for {
		cur := b.end.Load()
		if end <= cur || b.end.CompareAndSwap(cur, end) {
			break
		}
	}
	if b.end.Load()-b.started.Load() < writebackBytes {
		return
	}
	b.once.Do(func() { go b.run() })
	select {
	case b.kick <- struct{}{}:
	default:
	}
}

func (b *writeback) run() {
	defer close(b.done)
	for {
		select {
		case <-b.stop:
			return
		case <-b.kick:
		}
		// A kick can outlive the step that sent it; hand over only full steps.
		start, end := b.started.Load(), b.end.Load()
		if end-start < writebackBytes {
			continue
		}
		if writebackHook != nil {
			writebackHook(start, end-start)
		}
		// A failed hint costs only the bound it would have kept; the seal fsync
		// still reports any real write error.
		_ = startWriteback(b.file, start, end-start)
		b.started.Store(end)
	}
}

// close stops the goroutine and waits for an in-flight call, so the file is never used after the segment closes it.
func (b *writeback) close() {
	b.once.Do(func() { close(b.done) })
	close(b.stop)
	<-b.done
}

// writebackHook, when non-nil, receives every range handed to the kernel so tests can assert the bound.
var writebackHook func(off, n int64)
