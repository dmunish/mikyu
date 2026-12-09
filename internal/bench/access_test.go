package bench

import (
	"testing"
	"time"

	"github.com/dmunish/mikyu/internal/daemon"
	"github.com/dmunish/mikyu/internal/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRemoteAccessRequiresTarget(t *testing.T) {
	opts := baseOptions(t, ModeProduce)
	opts.Spec = asyncSpec()
	opts.Workload.Duration = time.Second
	opts.Access = AccessRemote

	_, err := Run(t.Context(), opts)
	require.ErrorIs(t, err, ErrUsage)
}

func TestDaemonAccess(t *testing.T) {
	opts := baseOptions(t, ModeProduce)
	opts.Access = AccessDaemon
	opts.Workload.Duration = 500 * time.Millisecond

	res, err := Run(t.Context(), opts)
	require.NoError(t, err)
	require.True(t, res.Complete)
	assert.Equal(t, "daemon", res.Access)
	assert.NotEmpty(t, res.AccessTarget)
	assert.Greater(t, res.Metrics.Producers.Messages, int64(0))

	resources := res.Metrics.Resources
	require.NotNil(t, resources, "both processes report what the window cost")
	assert.Positive(t, resources.Broker.CPUCoresMean)
	assert.Positive(t, resources.Broker.CPUNSPerMsg)
	assert.Positive(t, resources.Broker.MemPeakBytes)
	assert.Positive(t, resources.Broker.PeakRSSBytes)
	require.NotNil(t, resources.Client, "the bench is its own process under daemon access")
	assert.Positive(t, resources.Client.CPUCoresMean)
	assert.Positive(t, resources.Client.PeakRSSBytes)
	assert.NotContains(t, res.Notes, "broker resources include the load generator; use --access daemon to separate them")
	assert.False(t, daemon.IsDaemonAlive(res.AccessTarget), "a non-persisted daemon must be stopped")
}

func TestDaemonPersistKeepsDaemon(t *testing.T) {
	opts := baseOptions(t, ModeProduce)
	opts.Access = AccessDaemon
	opts.Persist = true
	opts.Workload.Duration = 200 * time.Millisecond

	res, err := Run(t.Context(), opts)
	require.NoError(t, err)
	require.True(t, res.Complete)

	assert.True(t, daemon.IsDaemonAlive(res.AccessTarget), "a persisted daemon must stay up")
	t.Cleanup(func() { _ = daemon.SendShutdownSignal(res.AccessTarget, spec.BuiltinSession()) })

	require.NoError(t, daemon.SendShutdownSignal(res.AccessTarget, spec.BuiltinSession()))
	assert.Eventually(t, func() bool { return !daemon.IsDaemonAlive(res.AccessTarget) }, 10*time.Second, 50*time.Millisecond,
		"the daemon must stop after the shutdown signal")
}
