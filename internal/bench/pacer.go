package bench

import (
	"context"
	"sync/atomic"
	"time"
)

// pacer issues one ticket per batch at the offered message rate and tracks how far the workers lag it.
// The rate may change while it runs; a rate of zero pauses it without accruing debt.
type pacer struct {
	batch int64

	rate     atomic.Uint64 // offered messages per second
	interval atomic.Int64  // nanoseconds between tickets; 0 while paused
	next     atomic.Int64  // unix nanoseconds of the next ticket due
	issued   atomic.Int64
	started  atomic.Int64
}

// newPacer returns a pacer for batches of batch messages at rate messages per second.
func newPacer(batch int, rate uint64) *pacer {
	p := &pacer{batch: int64(batch)}
	p.next.Store(time.Now().UnixNano())
	p.setRate(rate)
	return p
}

// setRate changes the offered rate; leaving a pause restarts the clock so the pause is not owed.
func (p *pacer) setRate(rate uint64) {
	p.rate.Store(rate)
	interval := int64(0)
	if rate > 0 {
		interval = max(p.batch*int64(time.Second)/int64(rate), 1)
	}
	if p.interval.Swap(interval) == 0 && interval > 0 {
		p.next.Store(time.Now().UnixNano())
	}
}

// offered returns the current offered rate in messages per second.
func (p *pacer) offered() uint64 { return p.rate.Load() }

// take records that a worker picked up a ticket.
func (p *pacer) take() { p.started.Add(1) }

// backlog returns the messages due by now that no worker has started.
func (p *pacer) backlog(now time.Time) int64 {
	pending := p.issued.Load() - p.started.Load()
	if interval := p.interval.Load(); interval > 0 {
		if late := now.UnixNano() - p.next.Load(); late >= 0 {
			pending += late/interval + 1
		}
	}
	return max(pending, 0) * p.batch
}

// run sends each ticket's scheduled time into tickets until until reports true or ctx ends, then closes tickets.
func (p *pacer) run(ctx context.Context, tickets chan<- time.Time, until func() bool) {
	defer close(tickets)
	p.next.Store(time.Now().UnixNano())
	for {
		if ctx.Err() != nil || until() {
			return
		}
		interval := p.interval.Load()
		if interval == 0 {
			p.next.Store(time.Now().UnixNano())
			if !sleepCtx(ctx, 5*time.Millisecond) {
				return
			}
			continue
		}
		now := time.Now().UnixNano()
		for {
			next, interval := p.next.Load(), p.interval.Load()
			if interval == 0 || next > now {
				break
			}
			select {
			case tickets <- time.Unix(0, next):
			case <-ctx.Done():
				return
			}
			p.issued.Add(1)
			p.next.CompareAndSwap(next, next+interval) // a rate change may have restarted the clock
			if until() {
				return
			}
		}
		if wait := time.Until(time.Unix(0, p.next.Load())); wait > 0 {
			if !sleepCtx(ctx, min(wait, time.Millisecond)) {
				return
			}
		}
	}
}
