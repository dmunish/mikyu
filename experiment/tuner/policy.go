package main

import (
	"fmt"
	"math"
	"time"
)

// setting is one point in the search space: the two coupled flush knobs.
type setting struct {
	Wait  time.Duration // max_flush_wait
	Bytes int64         // max_flush_bytes
}

// String renders a setting the way the CSV and logs show it.
func (s setting) String() string { return fmt.Sprintf("wait=%s bytes=%d", s.Wait, s.Bytes) }

// space is the box the tuners search, normalized to [0,1]² in log space so a step means the same on either axis.
type space struct {
	MinWait, MaxWait   time.Duration
	MinBytes, MaxBytes int64
}

// defaultSpace is EXPERIMENT.md §7: wait in [0.2 ms, 50 ms], bytes in [16 KiB, 4 MiB].
var defaultSpace = space{
	MinWait: 200 * time.Microsecond, MaxWait: 50 * time.Millisecond,
	MinBytes: 16 << 10, MaxBytes: 4 << 20,
}

// normalize maps s into [0,1]², clamping points outside the box.
func (sp space) normalize(s setting) (x, y float64) {
	return unitLog(float64(s.Wait), float64(sp.MinWait), float64(sp.MaxWait)),
		unitLog(float64(s.Bytes), float64(sp.MinBytes), float64(sp.MaxBytes))
}

// denormalize maps a point of [0,1]² back to a setting, clamping and rounding to whole microseconds and KiB.
func (sp space) denormalize(x, y float64) setting {
	wait := fromUnitLog(x, float64(sp.MinWait), float64(sp.MaxWait))
	bytes := fromUnitLog(y, float64(sp.MinBytes), float64(sp.MaxBytes))
	return setting{
		Wait:  time.Duration(math.Round(wait/float64(time.Microsecond))) * time.Microsecond,
		Bytes: int64(math.Round(bytes/1024)) * 1024,
	}
}

// stride is one local step, ×√2, on each normalized axis.
func (sp space) stride() point {
	return point{math.Ln2 / 2 / math.Log(float64(sp.MaxWait)/float64(sp.MinWait)), math.Ln2 / 2 / math.Log(float64(sp.MaxBytes)/float64(sp.MinBytes))}
}

// unitLog places v on [lo, hi] in log space, clamped to [0,1].
func unitLog(v, lo, hi float64) float64 {
	if v <= lo {
		return 0
	}
	if v >= hi {
		return 1
	}
	return math.Log(v/lo) / math.Log(hi/lo)
}

// fromUnitLog inverts unitLog.
func fromUnitLog(u, lo, hi float64) float64 {
	u = min(max(u, 0), 1)
	return lo * math.Exp(u*math.Log(hi/lo))
}

// observation is what a policy sees at the end of one control interval.
type observation struct {
	At        time.Time
	Rows      int           // measured seconds the client reported; 0 means there is nothing to judge
	P99       time.Duration // the interval's corrected client p99; 0 when no append completed
	Signal    time.Duration // median of the last three non-empty interval p99s
	Baseline  time.Duration // median interval p99 over recent Hold intervals before this one; 0 until there are enough
	Delivered float64       // share of offered messages acknowledged; -1 when nothing was offered
	Offered   float64       // messages per second the client meant to send; 0 in a closed loop
	Samples   uint64        // append calls completed in the interval
	Current   setting       // the queue's effective setting as the snapshot reports it
	Commits   float64       // wal_commits per second over the interval
}

// share is the delivered share, taken as 1 when nothing was offered.
func (o observation) share() float64 {
	if o.Delivered < 0 {
		return 1
	}
	return o.Delivered
}

// delivers reports whether the interval carried its load.
func (o observation) delivers() bool { return o.share() >= deliveredMin }

// score reads one interval as a setting's score.
func (o observation) score() score {
	return score{P99: o.Signal, Delivered: o.share(), Commits: o.Commits}
}

// stateAdapt is the state label that freezes the baseline; leaving it starts a new one.
const stateAdapt = "adapt"

// decision is what a policy asks the loop to do; Apply false holds the current setting.
type decision struct {
	Apply   bool
	Next    setting
	State   string  // the policy's own state label, e.g. hold or stateAdapt
	Reason  string  // one word on why, for the CSV
	Scored  bool    // Fitness holds the score of the setting this interval measured
	Fitness float64 // lower is better
	Best    setting // the best setting found so far; zero when the policy keeps none
}

// policy decides one control interval at a time; implementations hold their own state.
type policy interface {
	Name() string
	Decide(obs observation) decision
}

// nullPolicy is arm N: it observes on the same cadence as a tuner and never changes anything.
type nullPolicy struct{}

func (nullPolicy) Name() string { return "null" }

func (nullPolicy) Decide(observation) decision { return decision{State: "observe", Reason: "null"} }

// policyOptions is what the policies need beyond their observations.
type policyOptions struct {
	Targets  targets
	Settle   int    // whole intervals discarded after a change, before the one that is scored
	Seed     uint64 // seed of a policy's random draws
	Remember int    // evaluations each PSO particle remembers; 0 remembers all
}

// newPolicy resolves a policy name.
func newPolicy(name string, o policyOptions) (policy, error) {
	scored := name == "ga" || name == "gt" || name == "gc" || name == "rs"
	aims := scored || name == "la" || name == "lt" || name == "sb"
	if aims && o.Targets.Latency <= 0 {
		return nil, fmt.Errorf("policy %s needs --objective", name)
	}
	if scored && o.Targets.Commits <= 0 {
		return nil, fmt.Errorf("policy %s needs --commit-target", name)
	}
	search := psoPolicy{name: name, space: defaultSpace, targets: o.Targets, swarm: newSwarm(o.Seed, o.Remember), settle: o.Settle}
	climb := climber{space: defaultSpace, objective: o.Targets.Latency, settle: o.Settle}
	trig := trigger{rule: ruleNoise, objective: o.Targets.Latency}
	switch name {
	case "null":
		return nullPolicy{}, nil
	case "ga":
		return &search, nil
	case "gc":
		search.capped = true
		return &search, nil
	case "rs":
		search.swarm.random = true
		return &search, nil
	case "sb":
		return newSafeBO(defaultSpace, o.Targets.Latency, o.Settle), nil
	case "gt":
		return &triggeredPSO{search: search, trig: trig}, nil
	case "la":
		return &alwaysLocal{climb: climb}, nil
	case "lt":
		return &triggeredLocal{climb: climb, trig: trig}, nil
	}
	return nil, fmt.Errorf("unknown policy %q (have: null, ga, gt, gc, rs, sb, la, lt)", name)
}
