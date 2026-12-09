package metrics

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Config controls collector cadence, retention, and histogram capture.
type Config struct {
	Interval   time.Duration
	History    int
	Histograms bool
	Disabled   bool
}

// Collector periodically materializes snapshots from a Registry and its sources.
type Collector struct {
	reg     *Registry
	cfg     Config
	sources []Source

	lastTick atomic.Pointer[Snapshot]
	history  *RingBuffer[Snapshot]

	mu       sync.Mutex
	subs     map[int]*subscriber
	nextSub  int
	started  bool
	stopped  bool
	stopOnce sync.Once
	stop     chan struct{}
	wg       sync.WaitGroup
}

type subscriber struct {
	ch      chan Snapshot
	dropped bool
}

// New builds a collector over reg with the given tick cadence.
func New(reg *Registry, cfg Config, sources ...Source) *Collector {
	if cfg.Interval <= 0 {
		cfg.Interval = time.Second
	}
	if cfg.History < 1 {
		cfg.History = 1
	}
	return &Collector{
		reg:     reg,
		cfg:     cfg,
		sources: sources,
		history: NewRingBuffer[Snapshot](cfg.History),
		subs:    make(map[int]*subscriber),
		stop:    make(chan struct{}),
	}
}

// Registry returns the collector's registry.
func (c *Collector) Registry() *Registry { return c.reg }

// Config returns the collector's configuration.
func (c *Collector) Config() Config { return c.cfg }

// Start launches the ticker goroutine. It is idempotent.
func (c *Collector) Start(ctx context.Context) {
	if c.cfg.Disabled {
		return
	}
	c.mu.Lock()
	if c.started || c.stopped {
		c.mu.Unlock()
		return
	}
	c.started = true
	c.mu.Unlock()
	c.wg.Add(1)
	go c.run(ctx)
}

// Stop terminates the ticker goroutine. It is idempotent and safe before Start.
func (c *Collector) Stop() {
	c.stopOnce.Do(func() {
		c.mu.Lock()
		c.stopped = true
		started := c.started
		c.mu.Unlock()
		close(c.stop)
		if started {
			c.wg.Wait()
		}
		c.mu.Lock()
		for id, sub := range c.subs {
			close(sub.ch)
			delete(c.subs, id)
		}
		c.mu.Unlock()
	})
}

// Snapshot materializes a fresh snapshot and records it as the latest.
func (c *Collector) Snapshot(ctx context.Context) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	snap := c.build(ctx)
	if last := c.lastTick.Load(); last != nil {
		inheritTick(last, &snap)
	}
	return snap, nil
}

// History returns buffered tick snapshots, oldest first.
func (c *Collector) History() []Snapshot { return c.history.Snapshot() }

// Subscribe returns a channel of snapshots and a cancel function.
func (c *Collector) Subscribe() (<-chan Snapshot, func()) {
	c.mu.Lock()
	if c.stopped || c.cfg.Disabled {
		ch := make(chan Snapshot)
		close(ch)
		c.mu.Unlock()
		return ch, func() {}
	}
	id := c.nextSub
	c.nextSub++
	ch := make(chan Snapshot, 1)
	c.subs[id] = &subscriber{ch: ch}
	c.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			c.mu.Lock()
			if sub, ok := c.subs[id]; ok {
				delete(c.subs, id)
				close(sub.ch)
			}
			c.mu.Unlock()
		})
	}
	return ch, cancel
}

func (c *Collector) run(ctx context.Context) {
	defer c.wg.Done()
	ticker := time.NewTicker(c.cfg.Interval)
	defer ticker.Stop()
	c.tick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stop:
			return
		case <-ticker.C:
			c.tick(ctx)
		}
	}
}

// tick builds one snapshot and derives everything that needs a baseline: rates
// and CPU from the previous tick, recent events from the start of the health window.
func (c *Collector) tick(ctx context.Context) {
	snap := c.build(ctx)
	prev := c.lastTick.Load()
	snap.Process.CPUCores = cpuCores(prev, snap)
	if prev != nil {
		computeRates(prev, &snap)
	}
	cutoff := snap.Timestamp.Add(-HealthWindow)
	base, ok := c.history.First(func(s *Snapshot) bool { return !s.Timestamp.Before(cutoff) })
	if !ok && prev != nil {
		base, ok = *prev, true
	}
	if ok {
		computeRecent(&base, &snap)
	} else {
		computeRecent(nil, &snap)
	}
	c.lastTick.Store(&snap)
	c.history.Push(snap)
	c.fanout(snap)
}

// inheritTick copies the tick-derived readings into an on-demand snapshot, so a
// caller polling between ticks never shrinks the window they were measured over.
func inheritTick(last *Snapshot, snap *Snapshot) {
	snap.Process.CPUCores = last.Process.CPUCores
	snap.RecentSec = last.RecentSec
	index := make(map[string]*QueueView, len(last.Queues))
	for i := range last.Queues {
		q := &last.Queues[i]
		index[QueueScope(q.Kind, q.Name)] = q
	}
	for i := range snap.Queues {
		q := &snap.Queues[i]
		if prev, ok := index[QueueScope(q.Kind, q.Name)]; ok {
			q.Rates, q.Recent = prev.Rates, prev.Recent
		}
	}
}

func (c *Collector) fanout(snap Snapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, sub := range c.subs {
		select {
		case sub.ch <- snap:
		default:
			if !sub.dropped {
				sub.dropped = true
				slog.Debug("metrics: dropping snapshots for slow subscriber")
			}
		}
	}
}

func (c *Collector) build(ctx context.Context) Snapshot {
	snap := Snapshot{Disabled: c.cfg.Disabled, Timestamp: time.Now()}
	snap.Locks.Observers = SnapshotLockObservers()
	for _, src := range c.sources {
		src.Collect(ctx, &snap)
	}
	c.mergeScopes(&snap)
	slices.SortFunc(snap.Queues, compareQueues)
	snap.Totals = totalize(snap)
	return snap
}

func (c *Collector) mergeScopes(snap *Snapshot) {
	if c.reg == nil {
		return
	}
	index := make(map[string]int, len(snap.Queues))
	for i, q := range snap.Queues {
		index[QueueScope(q.Kind, q.Name)] = i
	}
	for scope := range c.reg.Scopes() {
		if scope == nil {
			continue
		}
		counters, gauges, histograms := scope.read()
		if scope.Name() == ServerScope {
			snap.Server = serverView(counters, gauges, histograms, c.cfg.Histograms)
			continue
		}
		pos, ok := index[scope.Name()]
		if !ok {
			kind, name, isQueue := SplitQueueScope(scope.Name())
			if !isQueue {
				kind, name = kindInternal, scope.Name()
			}
			snap.Queues = append(snap.Queues, QueueView{Name: name, Kind: kind})
			pos = len(snap.Queues) - 1
			index[scope.Name()] = pos
		}
		qv := &snap.Queues[pos]
		// Sources and scopes both contribute instruments to the same queue view,
		// so merge rather than replace: a source's gauges must survive.
		mergeInt64(&qv.Counters, counters)
		mergeGauges(qv, gauges)
		if c.cfg.Histograms {
			mergeHistograms(&qv.Histograms, histograms)
		}
	}
	for i := range snap.Queues {
		fillTaskViews(&snap.Queues[i])
	}
}

// serverView assembles the wire server's view from its scope's labeled instruments.
func serverView(counters, gauges map[string]int64, histograms map[string]HistogramSnapshot, withHistograms bool) ServerView {
	v := ServerView{
		Connections:         gauges[ServerConnections],
		ConnectionsRejected: counters[ServerConnectionsRejected],
		AuthFailures:        counters[ServerAuthFailures],
	}
	ops := make(map[string]*OpView)
	op := func(name string) *OpView {
		if o, ok := ops[name]; ok {
			return o
		}
		o := &OpView{Op: name}
		ops[name] = o
		return o
	}
	for key, n := range counters {
		switch name, values := SplitLabeled(key); {
		case name == ServerOps && len(values) == 1:
			op(values[0]).Calls = n
		case name == ServerOpErrors && len(values) == 2:
			o := op(values[0])
			if o.Errors == nil {
				o.Errors = make(map[string]int64)
			}
			o.Errors[values[1]] = n
		}
	}
	if withHistograms {
		for key, h := range histograms {
			if name, values := SplitLabeled(key); name == ServerOpDuration && len(values) == 1 {
				op(values[0]).Duration = viewOf(h)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ops)) {
		v.Ops = append(v.Ops, *ops[name])
	}
	return v
}

// fillTaskViews copies the task driver's flow-control instruments into the typed
// views, which the engine source alone cannot fill: it never sees a dequeue.
func fillTaskViews(qv *QueueView) {
	if !qv.IsTask() {
		return
	}
	qv.Consumers.ParkedDequeue = qv.Gauges["parked_dequeue"]
	qv.Consumers.DequeueParkEvents = qv.Counters["dequeue_park_events"]
	qv.Backpressure.ConsumerParks += qv.Consumers.DequeueParkEvents
	qv.Backpressure.QueueFullEvents = qv.Counters["queue_full_events"]
	qv.Backpressure.RetryBudgetDrops = qv.Counters["retry_budget_drops"]
}

// taskGaugeFields names the task-scope gauges and the TaskView field each one
// fills. A name routed here appears only in QueueView.Tasks, never in Gauges.
var taskGaugeFields = map[string]func(*TaskView, int64){
	"active":         func(v *TaskView, n int64) { v.Active = n },
	"in_flight":      func(v *TaskView, n int64) { v.InFlight = n },
	"scheduled":      func(v *TaskView, n int64) { v.Scheduled = n },
	"dead_letters":   func(v *TaskView, n int64) { v.DeadLetters = n },
	"uncheckpointed": func(v *TaskView, n int64) { v.Uncheckpointed = n },
	"schedule_heap":  func(v *TaskView, n int64) { v.ScheduleHeap = n },
	"checkpoint_lsn": func(v *TaskView, n int64) { v.CheckpointLSN = n },
	"dirty":          func(v *TaskView, n int64) { v.Dirty = n },
	"checkpoint_lag": func(v *TaskView, n int64) { v.CheckpointLag = n },
}

// mergeGauges folds scope gauges into the queue view, routing task occupancy
// into Tasks so the snapshot carries one representation of each value.
func mergeGauges(qv *QueueView, gauges map[string]int64) {
	for name, value := range gauges {
		if setter, ok := taskGaugeFields[name]; ok {
			setter(&qv.Tasks, value)
			continue
		}
		if qv.Gauges == nil {
			qv.Gauges = make(map[string]int64, len(gauges))
		}
		qv.Gauges[name] = value
	}
}

func mergeInt64(dst *map[string]int64, src map[string]int64) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(map[string]int64, len(src))
	}
	maps.Copy((*dst), src)
}

func mergeHistograms(dst *map[string]HistogramView, src map[string]HistogramSnapshot) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(map[string]HistogramView, len(src))
	}
	for name, snap := range src {
		(*dst)[name] = viewOf(snap)
	}
}

func computeRates(prev *Snapshot, next *Snapshot) {
	elapsed := next.Timestamp.Sub(prev.Timestamp).Seconds()
	if elapsed <= 0 {
		return
	}
	prevIndex := make(map[string]QueueView, len(prev.Queues))
	for _, q := range prev.Queues {
		prevIndex[QueueScope(q.Kind, q.Name)] = q
	}
	for i := range next.Queues {
		p, ok := prevIndex[QueueScope(next.Queues[i].Kind, next.Queues[i].Name)]
		if !ok {
			continue
		}
		n := &next.Queues[i]
		n.Rates = Rates{
			AppendsPerSec:  rate(p.Counters["appends"], n.Counters["appends"], elapsed),
			ReadsPerSec:    rate(p.Counters["reads"], n.Counters["reads"], elapsed),
			EnqueuesPerSec: rate(p.Counters["enqueues"], n.Counters["enqueues"], elapsed),
			DequeuesPerSec: rate(p.Counters["dequeues"], n.Counters["dequeues"], elapsed),
			BytesInPerSec:  rate(p.Counters["bytes_in"], n.Counters["bytes_in"], elapsed),
			BytesOutPerSec: rate(p.Counters["bytes_out"], n.Counters["bytes_out"], elapsed),
		}
	}
}

// computeRecent records each queue's counter increases since base, the start of
// the health window; with no base every count is recent, since the node just started.
func computeRecent(base *Snapshot, next *Snapshot) {
	prevIndex := make(map[string]QueueView)
	if base != nil {
		next.RecentSec = next.Timestamp.Sub(base.Timestamp).Seconds()
		for _, q := range base.Queues {
			prevIndex[QueueScope(q.Kind, q.Name)] = q
		}
	}
	for i := range next.Queues {
		n := &next.Queues[i]
		p := prevIndex[QueueScope(n.Kind, n.Name)]
		n.Recent = nil
		for name, cur := range n.Counters {
			if delta := cur - p.Counters[name]; delta > 0 {
				if n.Recent == nil {
					n.Recent = make(map[string]int64)
				}
				n.Recent[name] = delta
			}
		}
	}
}

// cpuCores is the process's CPU time between two ticks per second of wall time: how many cores it kept busy.
func cpuCores(prev *Snapshot, next Snapshot) float64 {
	if prev == nil {
		return 0
	}
	wall := next.Timestamp.Sub(prev.Timestamp).Seconds()
	used := cpuSeconds(next.Process) - cpuSeconds(prev.Process)
	if wall <= 0 || used <= 0 {
		return 0
	}
	return used / wall
}

// cpuSeconds is the process's cumulative user and system CPU time.
func cpuSeconds(p ProcessView) float64 { return p.CPUSecondsUser + p.CPUSecondsSys }

func rate(prev, cur int64, elapsed float64) float64 {
	if cur <= prev {
		return 0
	}
	return float64(cur-prev) / elapsed
}

func totalize(snap Snapshot) TotalsView {
	t := TotalsView{Queues: len(snap.Queues)}
	for _, q := range snap.Queues {
		if v := q.Gauges["messages"]; v > 0 {
			t.Messages += uint64(v)
		}
		t.Bytes += q.Gauges["size_bytes"]
	}
	return t
}
