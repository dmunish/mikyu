package metrics

import (
	"context"
	"encoding/json"
	"strings"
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
		scope := reg.Scope(QueueScope("log", "q"))
		c := New(reg, Config{Interval: time.Second, History: 10})

		scope.Counter("records_in").Add(10)
		c.Start(t.Context())
		defer c.Stop()
		synctest.Wait()
		first, err := c.Snapshot(t.Context())
		require.NoError(t, err)
		firstQ, ok := first.Queue("q")
		require.True(t, ok)
		require.Empty(t, firstQ.Rates, "the first tick has no baseline")

		scope.Counter("records_in").Add(20)
		synctest.Sleep(time.Second)
		synctest.Wait()
		scope.Counter("records_in").Add(500) // between ticks: must not show up as a rate yet
		polled, err := c.Snapshot(t.Context())
		require.NoError(t, err)
		q, ok := polled.Queue("q")
		require.True(t, ok)
		assert.InDelta(t, 20, q.Rates["records_in"], 1e-9)
		assert.EqualValues(t, 530, q.Counters["records_in"], "counters are always current")
	})
}

// TestCollectorRecentEventsAgeOut: an event counts toward Recent for one health
// window after it happened, then drops out.
func TestCollectorRecentEventsAgeOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry(Config{})
		scope := reg.Scope(QueueScope("task", "q"))
		c := New(reg, Config{Interval: time.Second, History: 300})
		c.Start(t.Context())
		defer c.Stop()
		synctest.Wait()

		scope.Counter("enqueue_rejections").Inc()
		synctest.Sleep(time.Second)
		synctest.Wait()
		snap, err := c.Snapshot(t.Context())
		require.NoError(t, err)
		q, _ := snap.Queue("q")
		assert.EqualValues(t, 1, q.Recent["enqueue_rejections"])
		assert.InDelta(t, 1, snap.RecentSec, 1e-9)

		synctest.Sleep(HealthWindow + time.Second)
		synctest.Wait()
		snap, err = c.Snapshot(t.Context())
		require.NoError(t, err)
		q, _ = snap.Queue("q")
		assert.Zero(t, q.Recent["enqueue_rejections"], "an event older than the window has aged out")
		assert.EqualValues(t, 1, q.Counters["enqueue_rejections"])
		assert.InDelta(t, HealthWindow.Seconds(), snap.RecentSec, 1e-9)
	})
}

// TestMergeScopesTaskGauges: task occupancy lands in Gauges once, and the typed view reads it from there.
func TestMergeScopesTaskGauges(t *testing.T) {
	reg := NewRegistry(Config{})
	scope := reg.Scope(QueueScope("task", "jobs"))
	scope.Gauge("active").Set(3)
	scope.Gauge("in_flight").Set(1)
	scope.Gauge("ready").Set(2)
	scope.Gauge("dead_letters").Set(2)

	c := New(reg, Config{Interval: time.Hour})
	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	qv, ok := snap.QueueOf("task", "jobs")
	require.True(t, ok)
	assert.Equal(t, TaskView{Active: 3, InFlight: 1, Ready: 2, DeadLetters: 2}, qv.Tasks())
	assert.EqualValues(t, 3, qv.Gauges["active"])

	data, err := json.Marshal(qv)
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(string(data), `"active":3`), "one representation per reading")
}

// TestCollectorDropsRowsOfTheOtherKind: the engine registers every instrument under both kinds; a queue keeps only its own.
func TestCollectorDropsRowsOfTheOtherKind(t *testing.T) {
	reg := NewRegistry(Config{})
	logScope := reg.Scope(QueueScope("log", "events"))
	logScope.Counter("records_in").Add(5)
	logScope.Gauge("parked_dequeues").Set(0)
	logScope.Counter("experimental").Inc()
	taskScope := reg.Scope(QueueScope("task", "jobs"))
	taskScope.Gauge("parked_fetches").Set(0)
	taskScope.Counter("enqueue_rejections").Add(2)

	snap, err := New(reg, Config{Interval: time.Hour}).Snapshot(t.Context())
	require.NoError(t, err)
	events, _ := snap.QueueOf("log", "events")
	jobs, _ := snap.QueueOf("task", "jobs")
	assert.EqualValues(t, 5, events.Counters["records_in"])
	assert.NotContains(t, events.Gauges, "parked_dequeues")
	assert.EqualValues(t, 1, events.Counters["experimental"], "a key outside the table is kept for the snapshot")
	assert.NotContains(t, jobs.Gauges, "parked_fetches")
	assert.EqualValues(t, 2, jobs.Backpressure().EnqueueRejections)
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

// TestCollectorKeepsKindsApart: scopes match views by kind and name, never by name alone.
func TestCollectorKeepsKindsApart(t *testing.T) {
	reg := NewRegistry(Config{})
	reg.Prefixed("log").Scope("x").Counter("records_in").Add(7)
	reg.Prefixed("task").Scope("x").Counter("records_in").Add(2)
	reg.Prefixed("task").Scope("orphan").Counter("faults").Inc()
	src := SourceFunc(func(_ context.Context, dst *Snapshot) {
		dst.Queues = append(dst.Queues, QueueView{Name: "x", Kind: "task"}, QueueView{Name: "x", Kind: "log"})
	})
	c := New(reg, Config{Interval: time.Hour}, src)

	snap, err := c.Snapshot(t.Context())
	require.NoError(t, err)
	logView, _ := snap.QueueOf("log", "x")
	taskView, _ := snap.QueueOf("task", "x")
	assert.EqualValues(t, 7, logView.Counters["records_in"])
	assert.EqualValues(t, 2, taskView.Counters["records_in"])
	orphan, ok := snap.QueueOf("task", "orphan")
	require.True(t, ok, "a scope with no source view still reports under its own kind")
	assert.EqualValues(t, 1, orphan.Counters["faults"])
	first, _ := snap.Queue("x")
	assert.Equal(t, "log", first.Kind, "a shared name resolves log-first")
}

// TestGroupTrends: a group is judged against its position at the start of the
// window, and only once the window is long enough to judge.
func TestGroupTrends(t *testing.T) {
	at := time.Unix(1000, 0)
	base := Snapshot{Timestamp: at, Queues: []QueueView{{Name: "q", Kind: "log", Groups: []GroupView{
		{Name: "idle", Committed: 10, Lag: 0},
		{Name: "stuck", Committed: 10, Lag: 5, TimeLag: time.Second},
		{Name: "losing", Committed: 10, Lag: 5, TimeLag: time.Second},
		{Name: "coping", Committed: 10, Lag: 5, TimeLag: time.Second},
	}}}}
	next := func(window time.Duration) Snapshot {
		return Snapshot{Timestamp: at.Add(window), Queues: []QueueView{{Name: "q", Kind: "log", Groups: []GroupView{
			{Name: "idle", Committed: 10, Lag: 0},
			{Name: "stuck", Committed: 10, Lag: 7, TimeLag: time.Minute},
			{Name: "losing", Committed: 20, Lag: 9, TimeLag: 2 * time.Second},
			{Name: "coping", Committed: 20, Lag: 9, TimeLag: time.Second},
			{Name: "new", Committed: 1, Lag: 1},
		}}}}
	}

	snap := next(HealthWindow)
	computeRecent(&base, &snap)
	trends := map[string]GroupTrend{}
	for _, g := range snap.Queues[0].Groups {
		trends[g.Name] = g.Trend
	}
	assert.Equal(t, map[string]GroupTrend{
		"idle": TrendKeepingUp, "stuck": TrendStalled, "losing": TrendFallingBehind,
		"coping": TrendKeepingUp, "new": "",
	}, trends)

	short := next(time.Second)
	computeRecent(&base, &short)
	for _, g := range short.Queues[0].Groups {
		assert.Empty(t, g.Trend, "a one-second window judges nothing")
	}
}
