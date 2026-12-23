package main

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const ms = time.Millisecond

func TestTriggerNeedsKIntervalsEitherWay(t *testing.T) {
	tr := trigger{rule: ruleNoise, objective: 20 * ms}
	quiet := observation{Rows: 2, P99: 10 * ms, Signal: 10 * ms, Baseline: 10 * ms, Delivered: 1}
	loud, late := quiet, quiet
	loud.Signal, late.Signal = 13*ms, 21*ms
	require.False(t, tr.update(loud))
	require.False(t, tr.update(quiet), "one loud interval is noise")
	require.False(t, tr.update(loud))
	require.False(t, tr.update(observation{}), "an interval without rows neither counts nor resets")
	require.True(t, tr.update(late))
	require.True(t, tr.update(loud))
	require.True(t, tr.update(late), "one interval within the objective is not a recovery")
	require.True(t, tr.update(loud))
	require.False(t, tr.update(loud), "meeting the objective ends the search, however far above the old baseline")
}

func TestTriggerRulesReadTheirOwnSignal(t *testing.T) {
	spike := observation{Rows: 2, P99: 15 * ms, Signal: 10 * ms, Baseline: 10 * ms, Delivered: 1}
	noise := trigger{rule: ruleNoise, objective: 20 * ms}
	forty := trigger{rule: rule40, objective: 20 * ms}
	require.False(t, noise.violated(spike), "the median of three ignores one spike")
	require.True(t, forty.update(spike), "a single raw interval is enough at k = 1")
}

func TestTriggerViolations(t *testing.T) {
	tr := trigger{rule: ruleNoise, objective: 20 * ms}
	for name, tc := range map[string]struct {
		obs  observation
		want bool
	}{
		"quiet":               {observation{Signal: 11 * ms, Baseline: 10 * ms, Delivered: 1}, false},
		"above the baseline":  {observation{Signal: 13 * ms, Baseline: 10 * ms, Delivered: 1}, true},
		"no baseline yet":     {observation{Signal: 13 * ms, Delivered: 1}, false},
		"above the objective": {observation{Signal: 21 * ms, Baseline: 20 * ms, Delivered: 1}, true},
		"load not delivered":  {observation{Signal: 10 * ms, Baseline: 10 * ms, Delivered: 0.9}, true},
		"stalled":             {observation{Baseline: 10 * ms, Delivered: 0}, true},
		"closed loop":         {observation{Signal: 10 * ms, Baseline: 10 * ms, Delivered: -1}, false},
	} {
		require.Equal(t, tc.want, tr.violated(tc.obs), name)
	}
}

func TestFitnessPenalizesDistanceFromBothTargets(t *testing.T) {
	tg := targets{Latency: 10 * ms, Commits: 500}
	require.Zero(t, tg.fitness(observation{Samples: 1, P99: 10 * ms, Commits: 500}))
	require.InDelta(t, 3.0, tg.fitness(observation{Samples: 1, P99: 20 * ms, Commits: 500}), 1e-9)
	require.InDelta(t, 4.5, tg.fitness(observation{Samples: 1, P99: 10 * ms, Commits: 1000}), 1e-9)
	require.True(t, math.IsInf(tg.fitness(observation{Commits: 500}), 1), "a setting that completes nothing is the worst")
}

// bowl is a surface whose minimum sits at c.
func bowl(c point) func(point) float64 {
	return func(p point) float64 { return (p[0]-c[0])*(p[0]-c[0]) + (p[1]-c[1])*(p[1]-c[1]) }
}

// iterate evaluates n whole swarm iterations on f.
func iterate(t *testing.T, s *swarm, n int, f func(point) float64) {
	t.Helper()
	for range n * psoParticles {
		at := s.ask()
		for _, x := range at {
			require.True(t, x >= 0 && x <= 1, "particles stay in bounds: %v", at)
		}
		s.tell(f(at))
	}
}

func TestSwarmFindsTheMinimumAndRepeatsBySeed(t *testing.T) {
	for seed := range uint64(20) {
		a, b := newSwarm(seed, 0), newSwarm(seed, 0)
		iterate(t, a, 25, bowl(point{0.8, 0.1}))
		iterate(t, b, 25, bowl(point{0.8, 0.1}))
		got, ok := a.best()
		require.True(t, ok)
		require.Less(t, got.fitness, 0.01, "seed %d", seed)
		same, _ := b.best()
		require.Equal(t, got, same)
	}
}

func TestSwarmForgetsOldEvaluations(t *testing.T) {
	s := newSwarm(3, 2)
	iterate(t, s, 5, bowl(point{0.2, 0.2}))
	iterate(t, s, 2, func(point) float64 { return 9 })
	got, _ := s.best()
	require.Equal(t, 9.0, got.fitness, "two iterations on, nothing older is remembered")

	s = newSwarm(3, 0)
	iterate(t, s, 5, bowl(point{0.2, 0.2}))
	iterate(t, s, 2, func(point) float64 { return 9 })
	got, _ = s.best()
	require.Less(t, got.fitness, 1.0)
}

func TestPSOPolicyScoresOnlySettledIntervals(t *testing.T) {
	pol, err := newPolicy("ga", policyOptions{Targets: targets{Latency: 10 * ms, Commits: 500}, Settle: 1, Seed: 1})
	require.NoError(t, err)
	obs := observation{Rows: 2, Samples: 100, P99: 10 * ms, Commits: 500, Current: setting{Wait: 10 * ms, Bytes: 4 << 20}}

	d := pol.Decide(obs)
	require.True(t, d.Apply)
	require.False(t, d.Scored, "the starting setting is not a particle")
	first := d.Next

	obs.Current, obs.P99 = first, 90*ms
	d = pol.Decide(obs)
	require.False(t, d.Apply || d.Scored, "the interval holding the switch is discarded")

	d = pol.Decide(observation{Current: first})
	require.False(t, d.Apply || d.Scored, "an interval without rows does not use up the dwell")

	obs.P99 = 20 * ms
	d = pol.Decide(obs)
	require.True(t, d.Scored)
	require.InDelta(t, 3.0, d.Fitness, 1e-9)
	require.Equal(t, first, d.Best)
	require.True(t, d.Apply)
	require.NotEqual(t, first, d.Next)

	retry := pol.Decide(obs)
	require.True(t, retry.Apply, "an update that did not take is applied again")
	require.False(t, retry.Scored)
	require.Equal(t, d.Next, retry.Next)

	for _, name := range []string{"ga", "gt", "gc", "rs", "sb", "la", "lt"} {
		_, err = newPolicy(name, policyOptions{})
		require.ErrorContains(t, err, "--objective")
	}
	_, err = newPolicy("gt", policyOptions{Targets: targets{Latency: ms}})
	require.ErrorContains(t, err, "--commit-target")
}
