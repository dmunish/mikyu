package metrics

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCollectorTicksAtInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry(Config{})
		c := New(reg, Config{Interval: 100 * time.Millisecond, History: 10, Histograms: true})
		c.Start(t.Context())
		synctest.Sleep(350 * time.Millisecond)
		synctest.Wait()
		got := len(c.History())
		require.GreaterOrEqual(t, got, 3)
		require.LessOrEqual(t, got, 4)
		c.Stop()
	})
}

func TestCollectorSubscribeDropOnSlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry(Config{})
		c := New(reg, Config{Interval: 10 * time.Millisecond, History: 100})
		ch, cancel := c.Subscribe()
		defer cancel()
		c.Start(t.Context())
		synctest.Sleep(100 * time.Millisecond)
		synctest.Wait()
		assert.LessOrEqual(t, len(ch), 1, "slow subscriber buffers at most one snapshot")
		c.Stop()
	})
}

func TestCollectorStopIdempotent(t *testing.T) {
	reg := NewRegistry(Config{})
	c := New(reg, Config{Interval: time.Hour})
	c.Stop()
	c.Start(t.Context())
	c.Stop()
	c.Stop()
}

func TestCollectorDisabled(t *testing.T) {
	reg := NewRegistry(Config{})
	c := New(reg, Config{Disabled: true})
	c.Start(t.Context())
	ch, cancel := c.Subscribe()
	defer cancel()
	_, ok := <-ch
	assert.False(t, ok, "disabled collector returns a closed subscription")
	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	assert.True(t, snap.Disabled)
}

func TestCollectorMergesScopes(t *testing.T) {
	reg := NewRegistry(Config{})
	reg.Scope("b").Counter("appends").Add(2)
	reg.Scope("a").Gauge("messages").Set(5)
	c := New(reg, Config{Interval: time.Hour, Histograms: true})
	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	require.Len(t, snap.Queues, 2)
	assert.Equal(t, "a", snap.Queues[0].Name)
	assert.EqualValues(t, 5, snap.Queues[0].Gauges["messages"])
	assert.Equal(t, "b", snap.Queues[1].Name)
	assert.EqualValues(t, 2, snap.Queues[1].Counters["appends"])
	assert.Equal(t, 2, snap.Totals.Queues)
	assert.EqualValues(t, 5, snap.Totals.Messages)
}

func TestCollectorRunsSources(t *testing.T) {
	reg := NewRegistry(Config{})
	src := SourceFunc(func(_ context.Context, dst *Snapshot) {
		dst.Runtime.Goroutines = 42
		dst.Queues = append(dst.Queues, QueueView{Name: "from-source", Kind: "log"})
	})
	c := New(reg, Config{Interval: time.Hour}, src)
	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 42, snap.Runtime.Goroutines)
	q, ok := snap.Queue("from-source")
	require.True(t, ok)
	assert.Equal(t, "log", q.Kind)
}

// TestCollectorRatesSpanTicks: rates are measured tick to tick, and an on-demand
// snapshot between ticks reports the last tick's rate instead of shrinking the window.
func TestCollectorRatesSpanTicks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry(Config{})
		scope := reg.Scope("q")
		c := New(reg, Config{Interval: time.Second, History: 10})

		scope.Counter("appends").Add(10)
		c.Start(t.Context())
		defer c.Stop()
		synctest.Wait()
		first, err := c.Snapshot(t.Context())
		require.NoError(t, err)
		firstQ, ok := first.Queue("q")
		require.True(t, ok)
		require.Zero(t, firstQ.Rates.AppendsPerSec, "the first tick has no baseline")

		scope.Counter("appends").Add(20)
		synctest.Sleep(time.Second)
		synctest.Wait()
		scope.Counter("appends").Add(500) // between ticks: must not show up as a rate yet
		polled, err := c.Snapshot(t.Context())
		require.NoError(t, err)
		q, ok := polled.Queue("q")
		require.True(t, ok)
		assert.InDelta(t, 20, q.Rates.AppendsPerSec, 1e-9)
		assert.EqualValues(t, 530, q.Counters["appends"], "counters are always current")
	})
}

// TestCollectorRecentEventsAgeOut: an event counts toward Recent for one health
// window after it happened, then drops out.
func TestCollectorRecentEventsAgeOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry(Config{})
		scope := reg.Scope("q")
		c := New(reg, Config{Interval: time.Second, History: 300})
		c.Start(t.Context())
		defer c.Stop()
		synctest.Wait()

		scope.Counter("queue_full_events").Inc()
		synctest.Sleep(time.Second)
		synctest.Wait()
		snap, err := c.Snapshot(t.Context())
		require.NoError(t, err)
		q, _ := snap.Queue("q")
		assert.EqualValues(t, 1, q.Recent["queue_full_events"])
		assert.InDelta(t, 1, snap.RecentSec, 1e-9)

		synctest.Sleep(HealthWindow + time.Second)
		synctest.Wait()
		snap, err = c.Snapshot(t.Context())
		require.NoError(t, err)
		q, _ = snap.Queue("q")
		assert.Zero(t, q.Recent["queue_full_events"], "an event older than the window has aged out")
		assert.EqualValues(t, 1, q.Counters["queue_full_events"])
		assert.InDelta(t, HealthWindow.Seconds(), snap.RecentSec, 1e-9)
	})
}

func TestMergeScopesTaskGauges(t *testing.T) {
	reg := NewRegistry(Config{})
	scope := reg.Scope("jobs")
	scope.Gauge("active").Set(3)
	scope.Gauge("in_flight").Set(1)
	scope.Gauge("scheduled").Set(2)
	scope.Gauge("dead_letters").Set(2)
	scope.Gauge("parked_dequeue").Set(1)

	c := New(reg, Config{Interval: time.Hour})
	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	qv, ok := snap.Queue("jobs")
	require.True(t, ok)
	assert.EqualValues(t, 3, qv.Tasks.Active)
	assert.EqualValues(t, 1, qv.Tasks.InFlight)
	assert.EqualValues(t, 2, qv.Tasks.Scheduled)
	assert.EqualValues(t, 2, qv.Tasks.DeadLetters)
	assert.EqualValues(t, 1, qv.Gauges["parked_dequeue"])
	for _, name := range []string{"active", "in_flight", "scheduled", "dead_letters"} {
		assert.NotContains(t, qv.Gauges, name)
	}
}

func TestMergeScopesPartialTaskGauges(t *testing.T) {
	reg := NewRegistry(Config{})
	reg.Scope("jobs").Gauge("active").Set(4)

	c := New(reg, Config{Interval: time.Hour})
	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	qv, ok := snap.Queue("jobs")
	require.True(t, ok)
	assert.EqualValues(t, 4, qv.Tasks.Active)
	assert.Zero(t, qv.Tasks.InFlight)
	assert.Zero(t, qv.Tasks.CheckpointLag)

	data, err := json.Marshal(qv)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"active":4`)
	assert.NotContains(t, string(data), `"in_flight":4`)
}

// cpuSource reports a fixed GOMAXPROCS and a cumulative CPU time the test advances.
type cpuSource struct{ seconds float64 }

func (s *cpuSource) Collect(_ context.Context, dst *Snapshot) {
	dst.Runtime.GOMAXPROCS = 4
	dst.Process.CPUSecondsUser = s.seconds
}

func TestCollectorCPUCoresArePerTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &cpuSource{}
		c := New(NewRegistry(Config{}), Config{Interval: time.Second, History: 10}, src)
		c.Start(t.Context())
		defer c.Stop()
		synctest.Wait()

		src.seconds = 0.5
		synctest.Sleep(500 * time.Millisecond)
		mid, err := c.Snapshot(t.Context())
		require.NoError(t, err)
		assert.Zero(t, mid.Process.CPUCores, "an on-demand snapshot reports the last tick's reading")

		src.seconds = 2
		synctest.Sleep(500 * time.Millisecond)
		synctest.Wait()
		history := c.History()
		require.Len(t, history, 2)
		assert.InDelta(t, 2, history[1].Process.CPUCores, 1e-9,
			"2 CPU-seconds over 1 s is two cores, whatever on-demand snapshots ran in between")

		after, err := c.Snapshot(t.Context())
		require.NoError(t, err)
		assert.InDelta(t, 2, after.Process.CPUCores, 1e-9)
	})
}

func TestCPUCores(t *testing.T) {
	at := time.Unix(100, 0)
	snap := func(dt time.Duration, seconds float64) Snapshot {
		s := Snapshot{Timestamp: at.Add(dt)}
		s.Process.CPUSecondsUser, s.Process.CPUSecondsSys = seconds/2, seconds/2
		return s
	}
	prev := snap(0, 10)
	assert.InDelta(t, 1, cpuCores(&prev, snap(time.Second, 11)), 1e-9, "one busy core")
	assert.InDelta(t, 2.5, cpuCores(&prev, snap(2*time.Second, 15)), 1e-9, "user and system time both count")
	assert.Zero(t, cpuCores(nil, snap(time.Second, 11)), "no previous tick")
	assert.Zero(t, cpuCores(&prev, snap(0, 11)), "no elapsed time")
	assert.Zero(t, cpuCores(&prev, snap(time.Second, 9)), "a counter that went back")
}

// TestCollectorFillsTaskFlowControlViews: the task driver's counters reach the typed
// views that health and the UI read, not only the raw counter map.
func TestCollectorFillsTaskFlowControlViews(t *testing.T) {
	reg := NewRegistry(Config{})
	scope := reg.Scope(QueueScope("task", "jobs"))
	scope.Counter("queue_full_events").Add(2)
	scope.Counter("retry_budget_drops").Add(3)
	scope.Counter("dequeue_park_events").Add(4)
	scope.Gauge("parked_dequeue").Set(1)
	src := SourceFunc(func(_ context.Context, dst *Snapshot) {
		dst.Queues = append(dst.Queues, QueueView{Name: "jobs", Kind: "task"})
	})
	c := New(reg, Config{Interval: time.Hour}, src)

	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	q, ok := snap.QueueOf("task", "jobs")
	require.True(t, ok)
	assert.EqualValues(t, 2, q.Backpressure.QueueFullEvents)
	assert.EqualValues(t, 3, q.Backpressure.RetryBudgetDrops)
	assert.EqualValues(t, 4, q.Consumers.DequeueParkEvents)
	assert.EqualValues(t, 4, q.Backpressure.ConsumerParks)
	assert.EqualValues(t, 1, q.Consumers.ParkedDequeue)
}

// TestCollectorKeepsKindsApart: scopes match views by kind and name, never by name alone.
func TestCollectorKeepsKindsApart(t *testing.T) {
	reg := NewRegistry(Config{})
	reg.Prefixed("log").Scope("x").Counter("appends").Add(7)
	reg.Prefixed("task").Scope("x").Counter("appends").Add(2)
	reg.Prefixed("task").Scope("orphan").Counter("queue_faults").Inc()
	src := SourceFunc(func(_ context.Context, dst *Snapshot) {
		dst.Queues = append(dst.Queues, QueueView{Name: "x", Kind: "task"}, QueueView{Name: "x", Kind: "log"})
	})
	c := New(reg, Config{Interval: time.Hour}, src)

	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	logView, _ := snap.QueueOf("log", "x")
	taskView, _ := snap.QueueOf("task", "x")
	assert.EqualValues(t, 7, logView.Counters["appends"])
	assert.EqualValues(t, 2, taskView.Counters["appends"])
	orphan, ok := snap.QueueOf("task", "orphan")
	require.True(t, ok, "a scope with no source view still reports under its own kind")
	assert.EqualValues(t, 1, orphan.Counters["queue_faults"])
	first, _ := snap.Queue("x")
	assert.Equal(t, "log", first.Kind, "a shared name resolves log-first")
}
