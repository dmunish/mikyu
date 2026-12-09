package taskqueue

import (
	"time"

	"github.com/dmunish/mikyu/internal/metrics"
)

// taskMetrics caches a task queue's instruments so hot paths avoid map lookups.
type taskMetrics struct {
	enqueues           *metrics.Counter
	dequeues           *metrics.Counter
	acks               *metrics.Counter
	nacks              *metrics.Counter
	extends            *metrics.Counter
	leaseExpirations   *metrics.Counter
	enqueueRejections  *metrics.Counter
	deadLettered       *metrics.Counter
	deadLettersDropped *metrics.Counter
	deadLetterAcks     *metrics.Counter
	dequeueParks       *metrics.Counter
	enqueueDur         *metrics.Histogram
	deliveryDelay      *metrics.Histogram
	holdDur            *metrics.Histogram
	parkedDequeues     *metrics.Gauge
	active             *metrics.Gauge
	inFlight           *metrics.Gauge
	ready              *metrics.Gauge
	delayed            *metrics.Gauge
	oldestReadyAge     *metrics.Gauge
	deadLetters        *metrics.Gauge
	checkpointLag      *metrics.Gauge
	scheduleHeap       *metrics.Gauge
	uncheckpointed     *metrics.Gauge
}

func newTaskMetrics(scope *metrics.Scope) *taskMetrics {
	return &taskMetrics{
		enqueues:           scope.Counter("enqueues"),
		dequeues:           scope.Counter("dequeues"),
		acks:               scope.Counter("acks"),
		nacks:              scope.Counter("nacks"),
		extends:            scope.Counter("extends"),
		leaseExpirations:   scope.Counter("lease_expirations"),
		enqueueRejections:  scope.Counter("enqueue_rejections"),
		deadLettered:       scope.Counter("dead_lettered"),
		deadLettersDropped: scope.Counter("dead_letters_dropped"),
		deadLetterAcks:     scope.Counter("dead_letter_acks"),
		dequeueParks:       scope.Counter("dequeue_parks"),
		enqueueDur:         scope.Histogram("enqueue_duration", metrics.DurationBounds),
		deliveryDelay:      scope.Histogram("delivery_delay", metrics.DurationBounds),
		holdDur:            scope.Histogram("hold_duration", metrics.DurationBounds),
		parkedDequeues:     scope.Gauge("parked_dequeues"),
		active:             scope.Gauge("active"),
		inFlight:           scope.Gauge("in_flight"),
		ready:              scope.Gauge("ready"),
		delayed:            scope.Gauge("delayed"),
		oldestReadyAge:     scope.Gauge("oldest_ready_age"),
		deadLetters:        scope.Gauge("dead_letters"),
		checkpointLag:      scope.Gauge("checkpoint_lag"),
		scheduleHeap:       scope.Gauge("schedule_heap"),
		uncheckpointed:     scope.Gauge("uncheckpointed"),
	}
}

// publish writes the occupancy view into the queue scope.
func (m *taskMetrics) publish(v metrics.TaskView) {
	m.active.Set(v.Active)
	m.inFlight.Set(v.InFlight)
	m.deadLetters.Set(v.DeadLetters)
	m.checkpointLag.Set(v.CheckpointLag)
	m.scheduleHeap.Set(v.ScheduleHeap)
	m.uncheckpointed.Set(v.Uncheckpointed)
}

// viewLocked returns the queue's current occupancy. Callers hold q.mu.
func (q *queue) viewLocked() metrics.TaskView {
	if q.closed {
		return metrics.TaskView{}
	}
	// checkpointCovered is only ever set to a value at or below scanNext,
	// so the lag subtraction cannot underflow.
	return metrics.TaskView{
		Active:         int64(len(q.active)),
		InFlight:       q.inFlightCount,
		DeadLetters:    int64(len(q.dlq)),
		Uncheckpointed: int64(len(q.dlqUncheckpointed)),
		ScheduleHeap:   int64(len(q.schedule)),
		CheckpointLag:  int64(q.scanNext - q.checkpointCovered),
	}
}

// publishDue records, as of now, how many waiting tasks are due, how many are not yet, and how long the oldest due one has waited.
func (q *queue) publishDue(now time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var ready int64
	var oldest time.Time
	if !q.closed {
		ready, oldest = q.dueLocked(now)
	}
	waiting := int64(len(q.active)) - q.inFlightCount
	if q.closed {
		waiting = 0
	}
	var age time.Duration
	if ready > 0 {
		age = now.Sub(oldest)
	}
	q.m.ready.Set(ready)
	q.m.delayed.Set(waiting - ready)
	q.m.oldestReadyAge.Set(int64(age))
}

// dueLocked walks the schedule heap's due prefix, pruning every subtree that falls due after now, so it costs the backlog, not the queue.
func (q *queue) dueLocked(now time.Time) (ready int64, oldest time.Time) {
	var walk func(i int)
	walk = func(i int) {
		if i >= len(q.schedule) || q.schedule[i].due.After(now) {
			return
		}
		item := q.schedule[i]
		if state, ok := q.active[item.id]; ok && state.version == item.version && !state.inFlight {
			ready++
			if oldest.IsZero() || item.due.Before(oldest) {
				oldest = item.due
			}
		}
		walk(2*i + 1)
		walk(2*i + 2)
	}
	walk(0)
	return ready, oldest
}

// publishLocked mirrors driver state into the queue scope. Callers hold q.mu.
func (q *queue) publishLocked() {
	q.m.publish(q.viewLocked())
}

// recordEnqueue updates the enqueue counters and latency histogram.
func (q *queue) recordEnqueue(start time.Time) {
	q.m.enqueues.Inc()
	q.m.enqueueDur.Observe(time.Since(start).Seconds())
}

// recordDequeue updates the dequeue counter and how long the task waited past its due time.
func (q *queue) recordDequeue(due time.Time) {
	q.m.dequeues.Inc()
	q.m.deliveryDelay.Observe(max(time.Since(due).Seconds(), 0))
}

// recordSettle records how long a worker held a delivery before acking or nacking it.
func (q *queue) recordSettle(state *taskState) {
	q.m.holdDur.Observe(max(time.Since(state.deliveredAt).Seconds(), 0))
}

// recordStall counts a lease that expired and redelivers its task.
func (q *queue) recordStall() {
	q.m.leaseExpirations.Inc()
}
