package main

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCappedPSONeverMovesMoreThanAStepPerAxis(t *testing.T) {
	h := defaultSpace.stride()
	for seed := range uint64(20) {
		seen, made := simulate(t, "gc", seed, 0.05, stepLoad)
		for i, d := range made {
			if !d.Apply {
				continue
			}
			x0, y0 := defaultSpace.normalize(seen[i].Current)
			x1, y1 := defaultSpace.normalize(d.Next)
			require.LessOrEqual(t, math.Abs(x1-x0), h[0]+0.002, "seed %d at %d s: %s to %s", seed, 2*i, seen[i].Current, d.Next)
			require.LessOrEqual(t, math.Abs(y1-y0), h[1]+0.008, "seed %d at %d s: %s to %s (whole KiB)", seed, 2*i, seen[i].Current, d.Next)
		}
	}
}

func TestCappedSwarmScoresWhereItGotTo(t *testing.T) {
	s := newSwarm(1, 3)
	s.particles[0].at = point{0.9, 0.5}
	s.reach(point{0.2, 0.5}, point{0.1, 0.1})
	require.InDelta(t, 0.3, s.ask()[0], 1e-12)
	require.Equal(t, 0.5, s.ask()[1])
	require.Zero(t, s.particles[0].velocity, "the scatter is not a move")
	s.tell(1)
	require.InDelta(t, 0.3, s.particles[0].memory[0].at[0], 1e-12)

	s.next = 0
	s.particles[0].at, s.particles[0].velocity = point{0.8, 0.5}, point{0.5, 0}
	s.reach(point{0.3, 0.5}, point{0.1, 0.1})
	require.InDelta(t, 0.1, s.particles[0].velocity[0], 1e-12, "the velocity is the move really made")
}

func TestRandomSearchSharesPSOsBudgetAndFirstDraws(t *testing.T) {
	ga, rs := newSwarm(4, 3), newSwarm(4, 3)
	rs.random = true
	for i := range 6 * psoParticles {
		if i < psoParticles {
			require.Equal(t, ga.ask(), rs.ask())
		}
		ga.tell(bowl(point{0.5, 0.5})(ga.ask()))
		rs.tell(bowl(point{0.5, 0.5})(rs.ask()))
	}
	near := func(s *swarm) (n int) {
		for _, p := range s.particles {
			if bowl(point{0.5, 0.5})(p.at) < 0.02 {
				n++
			}
		}
		return n
	}
	require.Greater(t, near(ga), near(rs), "the swarm closes in, random draws do not")
	_, a := simulate(t, "ga", 2, 0.05, stepLoad)
	_, b := simulate(t, "rs", 2, 0.05, stepLoad)
	require.Equal(t, moves(a, 0, 240), moves(b, 0, 240), "one setting per dwell either way")
}

func TestPosteriorMatchesTheClosedForm(t *testing.T) {
	k := kernel{amp: 2, reach: 0.5, load: 1, noise: 0.5}
	a, b := input{at: point{0, 0}}, input{at: point{0.5, 0}, load: 1}
	p := k.condition([]input{a}, []float64{3}, []input{a, b})
	c := 4 * math.Exp(-1)
	require.InDelta(t, 4/4.25*3, p.mean[0], 1e-12)
	require.InDelta(t, c/4.25*3, p.mean[1], 1e-12)
	require.InDelta(t, math.Sqrt(4-c*c/4.25), p.sd[1], 1e-12)

	// upperAfter must agree with refitting on the reading it imagines.
	q := k.condition([]input{a, b}, []float64{3, p.lower(1)}, []input{a, b})
	require.InDelta(t, q.upper(0), p.upperAfter(0, 1), 1e-9)
	require.InDelta(t, 2.0, k.condition(nil, nil, []input{a}).sd[0], 1e-12, "with no readings it is the prior")
}

func TestSafeBOKeepsToSettingsItCanVouchFor(t *testing.T) {
	b := newSafeBO(defaultSpace, 5*ms, 1)
	obs := observation{Rows: 2, Samples: 100, P99: 2 * ms, Delivered: 1, Offered: 20_000, Commits: 500, Current: start}
	b.Decide(obs)
	require.Equal(t, start, b.lattice[b.want], "it starts where the queue is")
	require.Len(t, b.index, len(b.lattice))
	require.Contains(t, b.index, setting{Wait: 10 * ms, Bytes: 64 << 10})
	b.read(obs)
	at := []input{{b.cells[b.want], logLoad(obs)}, {point{0, 0}, logLoad(obs)}, {b.cells[b.want], math.Log(80_000)}}
	p := latencyModel.condition(b.seen, b.latency, at)
	require.Less(t, p.upper(0), 0.0)
	require.Positive(t, p.upper(1), "far settings stay unproven")
	require.Positive(t, p.upper(2), "so does the same setting under a much higher load")

	next, reason := b.choose(logLoad(obs))
	require.NotEqual(t, "recover", reason)
	require.LessOrEqual(t, p.k.condition(b.seen, b.latency, []input{{b.cells[next], logLoad(obs)}}).upper(0), 0.0)
}

func TestSafeBORecoversOneStepAtATime(t *testing.T) {
	b := newSafeBO(defaultSpace, 5*ms, 1)
	obs := observation{Rows: 2, Samples: 100, P99: 8 * ms, Delivered: 1, Offered: 80_000, Commits: 500, Current: start}
	b.Decide(obs)
	b.read(obs)
	next, reason := b.choose(logLoad(obs))
	require.Equal(t, "recover", reason)
	h := defaultSpace.stride()
	require.InDelta(t, h[0], b.cells[b.want][0]-b.cells[next][0], 1e-9, "a shorter wait goes first")

	obs.P99, obs.Delivered = 6*time.Millisecond, 0.5
	b.read(obs)
	require.InDelta(t, math.Log(boCap), b.latency[1], 1e-12, "failing to carry the load is as bad as it gets")
}
