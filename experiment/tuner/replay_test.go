package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// recorded returns a finished run's intervals, without its first 4 s; interval i ends at second 6+2i.
func recorded(t *testing.T, dir string) []observation {
	t.Helper()
	s, err := openSeries(context.Background(), filepath.Join(dir, "bench", "*", "series.csv"), time.Second)
	require.NoError(t, err)
	defer s.close()
	var out []observation
	for i := 4; i+1 < len(s.pending); i += 2 {
		c := summarize(s.pending[i : i+2])
		out = append(out, observation{Rows: c.Rows, P99: c.P99, Samples: c.Samples, Delivered: c.Delivered})
	}
	return out
}

// adapting replays the trigger over obs and returns its state after each interval.
func adapting(obs []observation, rule triggerRule, objective time.Duration) []bool {
	tr, base, smooth := trigger{rule: rule, objective: objective}, baseline{size: 30}, median3{}
	var out []bool
	for _, o := range obs {
		o.Signal, o.Baseline = smooth.push(o.P99), base.value()
		state := "hold"
		if tr.update(o) {
			state = stateAdapt
		}
		out = append(out, tr.adapting)
		base.follow(state, o.P99)
	}
	return out
}

// TestTriggerOnPhase0 replays both rules over the finished Phase 0 runs; -v prints the figures in EXPERIMENT.md §7.3.
func TestTriggerOnPhase0(t *testing.T) {
	const root = "../runs/phase0/"
	steady, err := filepath.Glob(root + "0b-*")
	require.NoError(t, err)
	if len(steady) == 0 {
		t.Skip("unpack results/phase0-runs.tar.gz into runs/ to replay it")
	}
	cliff, err := filepath.Glob(root + "0d-l090*to-20ms_4096K*")
	require.NoError(t, err)
	rate := func(rule triggerRule, objective time.Duration) float64 {
		n, fired := 0, 0
		for _, dir := range steady {
			obs := recorded(t, dir)
			n += len(obs)
			was := false
			for _, now := range adapting(obs, rule, objective) {
				if now && !was {
					fired++
				}
				was = now
			}
		}
		return float64(fired) / float64(n) * 120
	}
	for _, tc := range []struct {
		name     string
		rule     triggerRule
		falsePer float64 // most false triggers per 4 min allowed without the objective test
		lag      int     // most seconds allowed to notice the cliff
	}{{"noise", ruleNoise, 0.5, 6}, {"forty", rule40, 3, 4}} {
		noObjective, full := rate(tc.rule, time.Hour), rate(tc.rule, 11900*time.Microsecond)
		t.Logf("%s: false triggers per 4 min at 0.5C: %.1f, and %.1f with the objective test at 11.9 ms", tc.name, noObjective, full)
		require.LessOrEqual(t, noObjective, tc.falsePer)
		for _, dir := range cliff {
			lag := -1
			for i, on := range adapting(recorded(t, dir), tc.rule, time.Hour) {
				if at := 6 + 2*i - 30; on && at > 0 {
					lag = at
					break
				}
			}
			t.Logf("%s: %s noticed after %d s", tc.name, strings.TrimPrefix(filepath.Base(dir), "0d-l090-"), lag)
			require.Positive(t, lag)
			require.LessOrEqual(t, lag, tc.lag)
		}
	}
}
