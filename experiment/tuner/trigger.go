package main

import "time"

// deliveredMin is the delivered share below which an interval violates, whatever its latency.
const deliveredMin = 0.95

// triggerRule is one way of telling a violation from noise, EXPERIMENT.md §7.3.
type triggerRule struct {
	Delta  float64 // how far above the baseline counts
	K      int     // consecutive intervals before the state changes, either way
	Smooth bool    // judge the median of the last three intervals instead of the newest one
}

var (
	ruleNoise = triggerRule{Delta: 0.20, K: 2, Smooth: true} // band taken from the measured noise
	rule40    = triggerRule{Delta: 0.40, K: 1}               // FrameMQ's §7.2 rule
)

// trigger decides when a tuner may act: it leaves Hold after K violations in a row, and returns after K intervals that meet the objective and carry the load. The baseline plays no part in returning: a higher load raises p99 even at the best setting, so waiting for the old baseline could mean searching forever.
type trigger struct {
	rule      triggerRule
	objective time.Duration
	adapting  bool
	streak    int // intervals in a row that argue for changing state
}

// signal is the p99 the rule judges.
func (t *trigger) signal(obs observation) time.Duration {
	if t.rule.Smooth {
		return obs.Signal
	}
	return obs.P99
}

// missed reports whether obs misses the objective or fails to carry the load.
func (t *trigger) missed(obs observation) bool {
	return t.signal(obs) > t.objective || !obs.delivers()
}

// violated reports whether obs misses the objective, fails to carry the load, or stands above the baseline.
func (t *trigger) violated(obs observation) bool {
	return t.missed(obs) || obs.Baseline > 0 && float64(t.signal(obs)) > float64(obs.Baseline)*(1+t.rule.Delta)
}

// update folds in one interval and reports whether the tuner should be adapting. An interval the client did not report changes nothing.
func (t *trigger) update(obs observation) bool {
	if obs.Rows == 0 {
		return t.adapting
	}
	stay := !t.violated(obs)
	if t.adapting {
		stay = t.missed(obs)
	}
	if stay {
		t.streak = 0
		return t.adapting
	}
	if t.streak++; t.streak >= t.rule.K {
		t.adapting, t.streak = !t.adapting, 0
	}
	return t.adapting
}
