package bench

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/dmunish/mikyu"
)

// runProduce drives the write path: a measured window, then drain.
func runProduce(ctx context.Context, r *runner) error {
	r.beginPhase(PhaseMeasure)
	r.beginMeasure(ctx)
	if err := r.produce(ctx, func() bool { return r.limitReached(r.written.Load()) }); err != nil {
		return err
	}
	r.endMeasure(time.Now())
	r.endPhase(time.Now())

	r.beginPhase(PhaseDrain)
	r.endPhase(time.Now())
	return nil
}

// produce runs one set of producer workers until until reports true or the context ends.
func (r *runner) produce(ctx context.Context, until func() bool) error {
	w := r.opts.Workload
	var wg sync.WaitGroup
	errCh := make(chan error, w.Workers)

	if r.pacer != nil {
		schedCtx, cancel := context.WithCancel(ctx)
		tickets := make(chan time.Time, 256)
		schedDone := make(chan struct{})
		go func() {
			defer close(schedDone)
			r.pacer.run(schedCtx, tickets, until)
		}()
		for range w.Workers {
			wg.Go(func() {
				if err := r.openProduceWorker(schedCtx, tickets); err != nil && !errors.Is(err, context.Canceled) {
					errCh <- err
				}
			})
		}
		wg.Wait()
		cancel()
		<-schedDone
	} else {
		for range w.Workers {
			wg.Go(func() {
				if err := r.closedProduceWorker(ctx, until); err != nil && !errors.Is(err, context.Canceled) {
					errCh <- err
				}
			})
		}
		wg.Wait()
	}

	select {
	case err := <-errCh:
		return err
	default:
		return ctx.Err()
	}
}

// closedProduceWorker appends as fast as the engine accepts until until fires.
func (r *runner) closedProduceWorker(ctx context.Context, until func() bool) error {
	w := r.opts.Workload
	bufs := makePayloadBuffers(w.Batch, w.MsgSize)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if until() {
			return nil
		}
		start := r.seq.Add(uint64(w.Batch)) - uint64(w.Batch)
		began := time.Now()
		if err := r.appendMessages(ctx, start, bufs); err != nil {
			return err
		}
		r.producers.Record(time.Since(began), int64(w.Batch))
	}
}

// openProduceWorker appends one batch per ticket, timing it from the ticket's scheduled send time.
func (r *runner) openProduceWorker(ctx context.Context, tickets <-chan time.Time) error {
	w := r.opts.Workload
	bufs := makePayloadBuffers(w.Batch, w.MsgSize)
	for scheduled := range tickets {
		r.pacer.take()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		obs := r.producers.Start(scheduled)
		start := r.seq.Add(uint64(w.Batch)) - uint64(w.Batch)
		if err := r.appendMessages(ctx, start, bufs); err != nil {
			return err
		}
		r.producers.Finish(obs, int64(w.Batch))
	}
	return nil
}

// appendMessages writes one batch of seeded payloads to a queue.
func (r *runner) appendMessages(ctx context.Context, start uint64, bufs [][]byte) error {
	w := r.opts.Workload
	batchIdx := start / uint64(w.Batch)
	if r.isLog() {
		for i := range w.Batch {
			payloadFor(w.Seed, start+uint64(i), bufs[i])
		}
		var opts []mikyu.AppendOption
		if w.Keys > 0 {
			opts = append(opts, mikyu.WithRecordKey(keyFor(start, w.Keys)))
		}
		q := r.logQueues[int(batchIdx%uint64(len(r.logQueues)))]
		if _, err := q.AppendBatch(ctx, bufs[:w.Batch], opts...); err != nil {
			return err
		}
	} else {
		q := r.taskQueues[int(batchIdx%uint64(len(r.taskQueues)))]
		for i := range w.Batch {
			payloadFor(w.Seed, start+uint64(i), bufs[i])
			if _, err := q.Enqueue(ctx, bufs[i]); err != nil {
				return err
			}
		}
	}
	n := int64(w.Batch) * int64(w.MsgSize)
	r.written.Add(n)
	r.addPhaseBytes(n)
	return nil
}

// makePayloadBuffers allocates one reusable buffer per message in a batch.
func makePayloadBuffers(batch, size int) [][]byte {
	bufs := make([][]byte, batch)
	for i := range bufs {
		bufs[i] = make([]byte, size)
	}
	return bufs
}

// keyFor renders the compaction key for a record.
func keyFor(offset uint64, keys int) []byte {
	return fmt.Appendf(nil, "key-%d", offset%uint64(keys))
}

// sleepCtx waits for d or until the context ends, reporting whether the wait completed.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
