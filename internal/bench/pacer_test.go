package bench

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// drain consumes tickets for d and returns how many arrived.
func drain(t *testing.T, p *pacer, d time.Duration) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	tickets := make(chan time.Time, 16)
	go p.run(ctx, tickets, func() bool { return false })
	n := 0
	for range tickets {
		p.take()
		n++
	}
	return n
}

func TestPacerIssuesOneTicketPerBatch(t *testing.T) {
	p := newPacer(10, 1000) // 1000 msg/s in batches of 10: 100 tickets/s
	n := drain(t, p, 500*time.Millisecond)
	assert.InDelta(t, 50, n, 15)
	assert.Equal(t, uint64(1000), p.offered())
}

func TestPacerPausesAtZeroWithoutDebt(t *testing.T) {
	p := newPacer(1, 0)
	assert.Zero(t, drain(t, p, 100*time.Millisecond), "a paused pacer issues nothing")
	assert.Zero(t, p.backlog(time.Now()), "a pause is not owed")

	p.setRate(100)
	assert.InDelta(t, 10, drain(t, p, 100*time.Millisecond), 5, "leaving a pause starts from now")
}

func TestPacerRateChangeTakesEffect(t *testing.T) {
	p := newPacer(1, 50)
	ctx, cancel := context.WithTimeout(t.Context(), 600*time.Millisecond)
	defer cancel()
	tickets := make(chan time.Time, 16)
	go p.run(ctx, tickets, func() bool { return false })

	var fast atomic.Int64
	go func() {
		time.Sleep(300 * time.Millisecond)
		p.setRate(1000)
	}()
	start := time.Now()
	for scheduled := range tickets {
		p.take()
		if scheduled.Sub(start) > 300*time.Millisecond {
			fast.Add(1)
		}
	}
	assert.Greater(t, fast.Load(), int64(100), "the raised rate paces the rest of the run")
}

func TestPacerBacklogCountsLateTickets(t *testing.T) {
	p := newPacer(4, 1000) // a ticket every 4 ms
	p.next.Store(time.Now().Add(-40 * time.Millisecond).UnixNano())
	backlog := p.backlog(time.Now())
	assert.GreaterOrEqual(t, backlog, int64(40), "ten late tickets of four messages")
	assert.Zero(t, backlog%4, "the backlog is whole batches")

	p.issued.Store(3)
	p.started.Store(1)
	assert.Greater(t, p.backlog(time.Now()), backlog, "issued tickets no worker took are still owed")
}

func TestPacerStopsWhenTheBoundFires(t *testing.T) {
	p := newPacer(1, 1_000_000)
	var calls atomic.Int64
	tickets := make(chan time.Time, 1024)
	done := make(chan struct{})
	go func() {
		p.run(t.Context(), tickets, func() bool { return calls.Add(1) > 50 })
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the pacer kept issuing after its bound fired")
	}
	_, open := <-tickets
	for open {
		_, open = <-tickets
	}
	require.LessOrEqual(t, p.issued.Load(), int64(50))
}
