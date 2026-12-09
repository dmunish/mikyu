package taskqueue

import (
	"context"
	"time"
)

// Nack re-queues a task for redelivery, or moves it to the DLQ when its attempt budget is exhausted.
func (q *queue) Nack(ctx context.Context, ref Ref, opts ...NackOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	defer q.publishLocked()
	if q.closed || q.closing {
		return ErrTaskClosed
	}
	if err := q.refreshLocked(ctx); err != nil {
		return err
	}
	state, err := q.resolveLeaseLocked(ref)
	if err != nil {
		return err
	}
	delay := ResolveNackOptions(state.task, opts...)
	q.recordSettle(state)
	if state.task.Attempts >= state.task.MaxAttempts {
		if q.maxDeadLetters > 0 && uint32(len(q.dlq)) >= q.maxDeadLetters {
			// Drop the oldest DLQ entry by offset.
			var oldestID string
			var oldestOff uint64 = ^uint64(0)
			for id, t := range q.dlq {
				if t.Offset < oldestOff {
					oldestOff = t.Offset
					oldestID = id
				}
			}
			if oldestID != "" {
				delete(q.dlq, oldestID)
				delete(q.dlqUncheckpointed, oldestID)
				q.m.deadLettersDropped.Inc()
			}
		}
		if _, err := q.storage.Append(ctx, encodeDeadLetterRecord(state.task)); err != nil {
			return err
		}
		q.dlq[state.task.ID] = cloneTask(state.task)
		q.dlqUncheckpointed[state.task.ID] = struct{}{}
		q.removeActiveLocked(state.task.ID)
		q.dirty++
		q.m.deadLettered.Inc()
		q.broadcastLocked()
		q.pruneScheduleLocked()
		q.m.nacks.Inc()
		return nil
	}
	q.markScheduledLocked(state)
	state.task.Lease = time.Time{}
	state.task.DeliveryID = ""
	state.nextAt = time.Now().Add(delay)
	state.version++
	q.pushScheduleLocked(state)
	q.dirty++
	q.broadcastLocked()
	q.pruneScheduleLocked()
	q.m.nacks.Inc()
	return nil
}
