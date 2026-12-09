//go:build unix

package node

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRuntimeSourcePlatform asserts the POSIX readers report non-negative values.
func TestRuntimeSourcePlatform(t *testing.T) {
	require.GreaterOrEqual(t, readProcessRSS(), int64(0))
	require.Positive(t, readProcessPeakRSS())
	require.GreaterOrEqual(t, readProcessThreads(), int64(0))
	require.GreaterOrEqual(t, readProcessFDs(), int64(0))
	if limit := readProcessMaxFDs(); limit > 0 {
		require.Less(t, readProcessFDs(), limit, "an open process sits under its own descriptor limit")
	}
	require.GreaterOrEqual(t, readProcessUserSeconds(), 0.0)
	require.GreaterOrEqual(t, readProcessSysSeconds(), 0.0)
}
