package node

import (
	"context"
	"time"

	"github.com/dmunish/mikyu/internal/manager"
	"github.com/dmunish/mikyu/internal/metrics"
	"github.com/dmunish/mikyu/internal/queue/taskqueue"
)

// MetricsConfig carries the session-level settings that shape the node's collector.
type MetricsConfig struct {
	Enabled    bool
	Interval   time.Duration
	History    int
	Histograms bool
}

// newRegistry builds the node's instrument registry from its session settings.
func newRegistry(mc MetricsConfig) *metrics.Registry {
	return metrics.NewRegistry(metrics.Config{Histograms: mc.Histograms})
}

// newCollector builds a collector over reg and the given sources, disabled when
// metrics are off.
func newCollector(reg *metrics.Registry, mc MetricsConfig, sources ...metrics.Source) *metrics.Collector {
	return metrics.New(reg, metrics.Config{
		Interval:   mc.Interval,
		History:    mc.History,
		Histograms: mc.Histograms,
		Disabled:   !mc.Enabled,
	}, sources...)
}

// Collector returns the node's metrics collector.
func (n *Node) Collector() *metrics.Collector { return n.metrics }

// dueSource has every task driver publish its due backlog before the collector reads the scopes.
type dueSource struct{ n *Node }

// Collect stamps each task queue's ready and delayed counts as of now.
func (s dueSource) Collect(context.Context, *metrics.Snapshot) {
	now := time.Now()
	for _, q := range s.n.installedTaskQueues() {
		taskqueue.PublishDue(q, now)
	}
}

// configSource stamps configuration facts into a snapshot: the session layer once, then each queue's sparse stored spec.
type configSource struct{ n *Node }

// Collect publishes the session defaults and every queue's stored spec, so consumers derive effective values themselves.
func (s configSource) Collect(_ context.Context, dst *metrics.Snapshot) {
	s.n.mu.RLock()
	defer s.n.mu.RUnlock()
	dst.Session = s.n.defaults
	for i := range dst.Queues {
		q := &dst.Queues[i]
		var kind manager.Kind
		switch {
		case q.IsLog():
			kind = manager.KindLog
		case q.IsTask():
			kind = manager.KindTask
		default:
			continue
		}
		if entry, ok := s.n.registry.Queues[registryKey(kind, q.Name)]; ok {
			q.Spec = entry.Spec
		}
	}
}

// Metrics returns the node's current live snapshot.
func (n *Node) Metrics(ctx context.Context) (metrics.Snapshot, error) {
	return n.metrics.Snapshot(ctx)
}
