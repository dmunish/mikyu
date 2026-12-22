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

// trigger decides when a tuner may act: it leaves Hold after K violations in a row and returns after K intervals without one.
type trigger struct {
	rule      triggerRule
	objective time.Duration
	adapting  bool
	streak    int // intervals in a row that argue for changing state
}

// violated reports whether obs misses the objective, stands above the baseline, or fails to deliver the load.
func (t *trigger) violated(obs observation) bool {
	signal := obs.P99
	if t.rule.Smooth {
		signal = obs.Signal
	}
	return signal > t.objective ||
		obs.Baseline > 0 && float64(signal) > float64(obs.Baseline)*(1+t.rule.Delta) ||
		obs.Delivered >= 0 && obs.Delivered < deliveredMin
}

// update folds in one interval and reports whether the tuner should be adapting. An interval the client did not report changes nothing.
func (t *trigger) update(obs observation) bool {
	if obs.Rows == 0 {
		return t.adapting
	}
	if t.violated(obs) == t.adapting {
		t.streak = 0
		return t.adapting
	}
	if t.streak++; t.streak >= t.rule.K {
		t.adapting, t.streak = !t.adapting, 0
	}
	return t.adapting
}
