package main

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// start is arm S's setting, which every run begins at.
var start = setting{Wait: 10 * ms, Bytes: 4 << 20}

// queue is a made-up broker with the shape Phase 0 measured: at most 256 messages per commit, a commit that lingers wait/8 unless bytes cut it short, and a client backlog when the load exceeds what that carries. It checks the tuners' logic; its numbers mean nothing.
type queue struct {
	rng     *rand.Rand
	noise   float64 // relative spread of an interval's p99
	at      setting
	backlog float64 // messages
	rate    float64 // messages per second
}

// interval runs the queue for 2 s and returns what the client and the broker report.
func (q *queue) interval() observation {
	const flush = 1.4 * float64(ms)
	linger := float64(q.at.Wait) / 8 * min(1, float64(q.at.Bytes)/(256<<10))
	cycle := (flush + linger) / float64(time.Second)
	capacity := 256 / cycle
	offered := q.rate * 2
	done := min(q.backlog+offered, capacity*2)
	q.backlog += offered - done
	busy := min(q.rate/capacity, 0.95)
	p99 := 1.2e-3 + cycle*(1+0.1*busy/(1-busy)) + q.backlog/capacity
	p99 *= 1 + q.noise*q.rng.NormFloat64()
	return observation{Rows: 2, Samples: uint64(done / 8), P99: time.Duration(p99 * float64(time.Second)), Delivered: done / offered, Offered: q.rate, Current: q.at, Commits: min(1/cycle, q.rate/64)}
}

// simulate drives a policy the way loop does and returns what it saw and decided, one entry per 2 s.
func simulate(t *testing.T, name string, seed uint64, noise float64, rate func(second int) float64) ([]observation, []decision) {
	t.Helper()
	pol, err := newPolicy(name, policyOptions{Targets: targets{Latency: 5100 * time.Microsecond, Commits: 440}, Settle: 1, Seed: seed, Remember: 3})
	require.NoError(t, err)
	q := &queue{rng: rand.New(rand.NewPCG(seed, 7)), noise: noise, at: start}
	base, smooth := baseline{size: 30}, median3{}
	var seen []observation
	var made []decision
	for s := 0; s < 240; s += 2 {
		q.rate = rate(s)
		obs := q.interval()
		obs.Baseline, obs.Signal = base.value(), smooth.push(obs.P99)
		d := pol.Decide(obs)
		base.follow(d.State, obs.P99)
		if d.Apply {
			q.at = d.Next
		}
		seen, made = append(seen, obs), append(made, d)
	}
	return seen, made
}

// Loads of the simulated queue, whose static default carries 96k messages per second.
func quietLoad(int) float64 { return 23_000 }

func rampLoad(second int) float64 {
	if second >= 60 && second < 180 {
		return 23_000 + 63_000*float64(second/5-11)/24
	}
	return 23_000
}

func stepLoad(second int) float64 {
	if second >= 60 && second < 180 {
		return 86_000
	}
	return 23_000
}

// moves counts applied decisions in [from, to) seconds.
func moves(made []decision, from, to int) int {
	n := 0
	for _, d := range made[from/2 : to/2] {
		if d.Apply {
			n++
		}
	}
	return n
}

func TestEveryPolicyStaysInBoundsAndRepeats(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"ga", "gt", "gc", "rs", "sb", "la", "lt"} {
		for seed := range uint64(20) {
			_, made := simulate(t, name, seed, 0.05, stepLoad)
			_, again := simulate(t, name, seed, 0.05, stepLoad)
			require.Equal(t, made, again)
			for _, d := range made {
				if d.Apply {
					sp := defaultSpace
					require.True(t, d.Next.Wait >= sp.MinWait && d.Next.Wait <= sp.MaxWait && d.Next.Bytes >= sp.MinBytes && d.Next.Bytes <= sp.MaxBytes, "%s: %s", name, d.Next)
				}
			}
		}
	}
}

func TestLocalPoliciesMoveOneStepFromTheLastGoodSetting(t *testing.T) {
	for _, name := range []string{"la", "lt"} {
		for seed := range uint64(20) {
			_, made := simulate(t, name, seed, 0.05, stepLoad)
			for i, d := range made {
				if !d.Apply || d.Best == (setting{}) {
					continue
				}
				x0, y0 := defaultSpace.normalize(d.Best)
				x1, y1 := defaultSpace.normalize(d.Next)
				require.LessOrEqual(t, math.Abs(x1-x0)+math.Abs(y1-y0), 0.065, "%s at %d s: %s from %s", name, 2*i, d.Next, d.Best)
			}
		}
	}
}

func TestTriggeredLocalRepairsAStepAndThenHolds(t *testing.T) {
	seen, made := simulate(t, "lt", 1, 0, stepLoad)
	require.Equal(t, 32, firstAdapt(made), "the median of three turns on the second late interval, and k = 2 needs one more")
	last := seen[89]
	require.LessOrEqual(t, last.P99, 5100*time.Microsecond)
	for i, d := range made[50:90] {
		require.NotEqual(t, stateAdapt, d.State, "at %d s nothing is left to fix", 100+2*i)
	}
	require.LessOrEqual(t, moves(made, 100, 180), 6, "one cheaper try per 30 s, and its undoing")
}

func TestTriggeredLocalNeverGoesCheaperThanItsStart(t *testing.T) {
	for seed := range uint64(20) {
		_, made := simulate(t, "lt", seed, 0, stepLoad)
		for _, d := range made {
			if d.Apply && d.State == stateRelax {
				require.LessOrEqual(t, d.Next.Wait, start.Wait)
			}
		}
	}
	_, made := simulate(t, "lt", 1, 0, quietLoad)
	require.Zero(t, moves(made, 0, 240), "a quiet system is left alone")
}

func TestLocalSearchLeavesACliffByDeliveredShare(t *testing.T) {
	c := climber{space: defaultSpace, objective: 5 * ms, settle: 1}
	at := setting{Wait: 20 * ms, Bytes: 4 << 20}
	c.start(at, score{P99: 900 * ms, Delivered: 0.7})
	next, _ := c.propose(faster)
	require.Equal(t, setting{Wait: 14142 * time.Microsecond, Bytes: 4 << 20}, next)
	for range 3 {
		require.False(t, c.observe(observation{Rows: 2, Samples: 1, Signal: 2 * time.Second, Delivered: 0.9, Current: next}))
	}
	obs := observation{Rows: 2, Samples: 1, Signal: 2 * time.Second, Delivered: 0.9, Current: next}
	require.True(t, c.observe(obs))
	again, reason := c.advance(obs, false)
	require.Equal(t, "faster", reason, "p99 rose with the backlog, but more of the load got through")
	require.Equal(t, 10*ms, again.Wait)
}

func TestLocalSearchReversesOnceThenGoesBack(t *testing.T) {
	c := climber{space: defaultSpace, objective: 5 * ms, settle: 1}
	c.start(start, score{P99: 6 * ms, Delivered: 1})
	next, _ := c.propose(faster)
	require.Less(t, next.Wait, start.Wait)
	judge := func(p99 time.Duration) (setting, string) {
		obs := observation{Rows: 2, Samples: 1, Signal: p99, Delivered: 1}
		for !c.observe(obs) {
		}
		return c.advance(obs, false)
	}
	next, reason := judge(7 * ms)
	require.Equal(t, "reverse", reason)
	require.Greater(t, next.Wait, start.Wait)
	next, reason = judge(8 * ms)
	require.Equal(t, "revert", reason)
	require.Equal(t, start, next)
	next, reason = judge(6 * ms)
	require.Equal(t, "faster", reason)
	require.Less(t, next.Bytes, start.Bytes, "then the other axis")
}

// firstAdapt is the index of the first adapting decision, or -1.
func firstAdapt(made []decision) int {
	for i, d := range made {
		if d.State == stateAdapt {
			return i
		}
	}
	return -1
}

func TestQuietLoadSeparatesTheArms(t *testing.T) {
	t.Parallel()
	count := map[string]int{}
	for _, name := range []string{"ga", "gt", "gc", "rs", "sb", "la", "lt"} {
		for seed := range uint64(20) {
			_, made := simulate(t, name, seed, 0.05, quietLoad)
			count[name] += moves(made, 0, 240)
		}
		t.Logf("%s: %.1f moves per quiet run", name, float64(count[name])/20)
	}
	require.Less(t, count["gt"], count["ga"]/10)
	require.Less(t, count["lt"], count["la"]/2)
}

// TestSimulatedLoads prints how each policy fares on the made-up queue with -v; the assertions hold only what the design promises.
func TestSimulatedLoads(t *testing.T) {
	t.Parallel()
	const seeds = 20
	for load, rate := range map[string]func(int) float64{"step": stepLoad, "ramp": rampLoad} {
		over := map[string]float64{}
		for _, name := range []string{"null", "ga", "gt", "gc", "rs", "sb", "la", "lt"} {
			var worst, n float64
			for seed := range uint64(seeds) {
				seen, made := simulate(t, name, seed, 0.05, rate)
				for _, o := range seen[30:90] {
					if o.P99 > 5100*time.Microsecond {
						over[name] += 2.0 / seeds
					}
					worst = max(worst, float64(o.P99)/1e6)
				}
				n += float64(moves(made, 60, 180)) / seeds
			}
			t.Logf("%s, %s: %.0f of 120 s over the objective, worst interval %.0f ms, %.1f moves", load, name, over[name], worst, n)
		}
		require.Less(t, over["lt"], over["ga"], load)
	}
}
