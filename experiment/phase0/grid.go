package main

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/dmunish/mikyu/internal/bench/result"
)

// baseLoad is the load every condition starts and ends at, EXPERIMENT.md §8.
const baseLoad = 0.25

// rampSteps is how many equal steps the ramp takes to reach the disturbed load.
const rampSteps = 24

// gridOptions shape the tuner grid of EXPERIMENT.md §6 and §8.
type gridOptions struct {
	Arms       []string
	Conditions []string
	Reps       int
	Timeline   [3]time.Duration // baseline, disturbed, recovery
	Disturbed  float64          // disturbed load as a fraction of capacity
	Targets    targets
}

// targets are what the tuners aim at, measured in the same session (EXPERIMENT.md §7.1, §9).
type targets struct {
	Objective duration `json:"objective"`     // L_t: 1.1 × the static default's median p99 at half capacity
	Commits   float64  `json:"commit_target"` // C_t: its median commits per second there
}

// gridArms maps the arms the driver can run to the tuner policy beside them. W holds the load check's witness for the whole run.
var gridArms = map[string]string{"S": "", "W": "", "N": "null", "GA": "ga", "GC": "gc", "RS": "rs", "SB": "sb", "GT": "gt", "LA": "la", "LT": "lt", "F": "", "R": ""}

// aims reports whether an arm's tuner works towards the targets.
func aims(arm string) bool { return gridArms[arm] != "" && arm != "N" }

// buildGrid plans repetition blocks: each holds every arm × condition once in random order, except that GA precedes the F and R built from it.
func buildGrid(base run, o planOptions) ([]run, error) {
	g := o.Grid
	for _, arm := range g.Arms {
		if _, ok := gridArms[arm]; !ok {
			return nil, fmt.Errorf("arm %q is not built (have: S, W, N, GA, GC, RS, SB, GT, LA, LT, F, R)", arm)
		}
	}
	if !slices.Contains(g.Arms, "GA") && (slices.Contains(g.Arms, "F") || slices.Contains(g.Arms, "R")) {
		return nil, errors.New("arms F and R are built from GA's run; add GA")
	}
	if slices.ContainsFunc(g.Arms, aims) && (g.Targets.Objective <= 0 || g.Targets.Commits <= 0) {
		return nil, errors.New("the tuner arms need --targets-from, or --objective and --commit-target")
	}
	rng := rand.New(rand.NewPCG(o.Seed, o.Seed^0x9e3779b97f4a7c15))
	var out []run
	for rep := 1; rep <= g.Reps; rep++ {
		var block []run
		for _, cond := range g.Conditions {
			schedule, err := conditionSchedule(cond, g, o.Capacity)
			if err != nil {
				return nil, err
			}
			for _, arm := range g.Arms {
				r := base
				r.Stage, r.Condition, r.Arm, r.Tuner, r.Rep = "grid", cond, arm, gridArms[arm], rep
				r.Load, r.Rate, r.Schedule = baseLoad, rateFor(baseLoad, o.Capacity), schedule
				r.Duration = duration(g.Timeline[0] + g.Timeline[1] + g.Timeline[2])
				r.DisturbAt, r.RecoverAt = duration(g.Timeline[0]), duration(g.Timeline[0]+g.Timeline[1])
				r.ID = gridID(cond, arm, rep)
				if aims(arm) {
					t := g.Targets
					r.Targets, r.TunerSeed = &t, uint64(rep)
				}
				if arm == "W" {
					r.Wait, r.Bytes = duration(witness.Wait), witness.Bytes
				}
				if arm == "F" || arm == "R" {
					r.Source = gridID(cond, "GA", rep)
				}
				block = append(block, r)
			}
		}
		rng.Shuffle(len(block), func(i, j int) { block[i], block[j] = block[j], block[i] })
		for i, r := range block {
			if r.Source == "" {
				continue
			}
			if at := slices.IndexFunc(block, func(x run) bool { return x.ID == r.Source }); at > i {
				block[i], block[at] = block[at], block[i]
			}
		}
		out = append(out, block...)
	}
	return out, nil
}

// gridID names one grid run.
func gridID(cond, arm string, rep int) string { return fmt.Sprintf("grid-%s-%s-r%02d", cond, arm, rep) }

// conditionSchedule renders a condition's load. Steady restates its rate at both edges, so every run records when its measured window began.
func conditionSchedule(cond string, g gridOptions, capacity float64) (string, error) {
	from, until := g.Timeline[0], g.Timeline[0]+g.Timeline[1]
	step := func(at time.Duration, load float64) string {
		return fmt.Sprintf("%s:rate=%d", at, rateFor(load, capacity))
	}
	var steps []string
	switch cond {
	case "steady":
		steps = append(steps, step(from, baseLoad))
	case "step":
		steps = append(steps, step(from, g.Disturbed))
	case "ramp":
		for i := range rampSteps {
			steps = append(steps, step(from+g.Timeline[1]*time.Duration(i)/rampSteps, baseLoad+(g.Disturbed-baseLoad)*float64(i+1)/rampSteps))
		}
	default:
		return "", fmt.Errorf("condition %q is not built (have: steady, step, ramp)", cond)
	}
	return strings.Join(append(steps, step(until, baseLoad)), ","), nil
}

// readTargets derives L_t and C_t from a campaign's completed 0b runs of the static default.
func readTargets(dir string) (targets, error) {
	m, err := readManifest(dir)
	if err != nil {
		return targets{}, err
	}
	var p99, commits []float64
	for _, r := range m.Runs {
		runDir := filepath.Join(dir, r.ID)
		if r.Stage != "0b" || r.Arm != "S" || !complete(runDir) {
			continue
		}
		benchDir, _ := benchRun(runDir)
		res, err := result.ReadResult(benchDir)
		if err != nil {
			return targets{}, err
		}
		rows, err := result.ReadSeries(benchDir)
		if err != nil {
			return targets{}, err
		}
		var sum float64
		var n int
		for _, row := range rows {
			if v, ok := row.Get(result.ColWALCommitRate); ok && row.Phase == "measure" {
				sum, n = sum+v, n+1
			}
		}
		if res.Metrics == nil || res.Metrics.Producers == nil || n == 0 {
			return targets{}, fmt.Errorf("%s has no latency or commit readings", r.ID)
		}
		p99 = append(p99, float64(res.Metrics.Producers.Latency.P99))
		commits = append(commits, sum/float64(n))
	}
	if len(p99) == 0 {
		return targets{}, errors.New("no completed 0b runs of the static default to take the targets from")
	}
	return targets{
		Objective: duration(time.Duration(1.1 * median(p99)).Round(time.Microsecond)),
		Commits:   median(commits),
	}, nil
}

// median returns the middle of v, averaging the two middles of an even count.
func median(v []float64) float64 {
	s := slices.Sorted(slices.Values(v))
	return (s[(len(s)-1)/2] + s[len(s)/2]) / 2
}
