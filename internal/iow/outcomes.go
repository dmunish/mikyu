package iow

import (
	"io"
	"sync"
	"syscall"
)

// outcomes tracks one writer's tagged submissions: how many completions each tag
// still owes, the first error seen, and the callback that fires when the last one
// lands. A tag submitted without a callback is waited on through wait, which is
// how Sync observes a lone fsync.
type outcomes struct {
	mu     sync.Mutex
	cond   *sync.Cond
	pend   map[uint32]int32
	res    map[uint32]int64
	want   map[uint32]int64 // bytes the tag's writes must transfer
	got    map[uint32]int64 // bytes they reported
	dones  map[uint32]func(error)
	closed bool
}

// newOutcomes builds empty tag bookkeeping for one writer.
func newOutcomes() *outcomes {
	o := &outcomes{
		pend:  make(map[uint32]int32),
		res:   make(map[uint32]int64),
		want:  make(map[uint32]int64),
		got:   make(map[uint32]int64),
		dones: make(map[uint32]func(error)),
	}
	o.cond = sync.NewCond(&o.mu)
	return o
}

// register records a submission before its operations reach the kernel, so a
// completion that lands immediately still finds the tag. It fails once closed.
func (o *outcomes) register(tag uint32, n int32, want int64, done func(error)) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return ErrClosed
	}
	o.pend[tag] += n
	o.want[tag] += want
	if done != nil {
		o.dones[tag] = done
	}
	return nil
}

// isClosed reports whether the bookkeeping has been shut down.
func (o *outcomes) isClosed() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.closed
}

// rollback removes a submission whose operations never reached the kernel.
func (o *outcomes) rollback(tag uint32, n int32, want int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.pend[tag] -= n
	o.want[tag] -= want
	if o.pend[tag] > 0 {
		return
	}
	o.forgetLocked(tag)
	delete(o.dones, tag)
}

// forgetLocked drops a tag's counts and outcome.
func (o *outcomes) forgetLocked(tag uint32) {
	delete(o.pend, tag)
	delete(o.res, tag)
	delete(o.want, tag)
	delete(o.got, tag)
}

// complete records one completion for tag. The last one either fires the tag's
// callback or, for a tag waited on through wait, keeps the outcome until the
// waiter consumes it.
func (o *outcomes) complete(tag uint32, res int64) {
	o.mu.Lock()
	n, ok := o.pend[tag]
	if !ok {
		o.mu.Unlock()
		return
	}
	if n > 0 {
		o.pend[tag] = n - 1
	}
	if res < 0 && o.res[tag] == 0 {
		o.res[tag] = res
	}
	if res > 0 {
		o.got[tag] += res
	}
	if o.pend[tag] != 0 {
		o.mu.Unlock()
		return
	}
	if o.dones[tag] == nil {
		// A waited tag keeps its first error in res for wait to read; deleting it
		// here would report a failed fsync as a success.
		o.cond.Broadcast()
		o.mu.Unlock()
		return
	}
	done := o.dones[tag]
	err := o.outcomeLocked(tag)
	o.forgetLocked(tag)
	delete(o.dones, tag)
	o.mu.Unlock()
	done(err)
}

// wait parks until every completion for tag has landed and reports the first
// error recorded for it.
func (o *outcomes) wait(tag uint32) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	for o.pend[tag] > 0 && !o.closed {
		o.cond.Wait()
	}
	if o.closed {
		return ErrClosed
	}
	err := o.outcomeLocked(tag)
	o.forgetLocked(tag)
	return err
}

// close marks the bookkeeping closed and wakes every waiter with ErrClosed. It
// reports whether this call closed it.
func (o *outcomes) close() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return false
	}
	o.closed = true
	o.cond.Broadcast()
	return true
}

// outcomeLocked renders a tag's outcome: its first kernel error as an errno, or
// io.ErrShortWrite when its writes reported fewer bytes than they carried. A
// short write is named over the -ECANCELED it causes further down a link chain.
func (o *outcomes) outcomeLocked(tag uint32) error {
	e := o.res[tag]
	if e != 0 && syscall.Errno(-e) != syscall.ECANCELED {
		return syscall.Errno(-e)
	}
	if o.got[tag] != o.want[tag] {
		return io.ErrShortWrite
	}
	if e != 0 {
		return syscall.Errno(-e)
	}
	return nil
}
