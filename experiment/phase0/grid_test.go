package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dmunish/mikyu/internal/bench"
	"github.com/dmunish/mikyu/internal/bench/result"
)

func gridPlan() planOptions {
	o := fullPlan()
	o.Stages = []string{"grid"}
	o.Grid = gridOptions{
		Arms: []string{"S", "N", "GA", "GT", "LA", "LT", "F", "R"}, Conditions: []string{"steady", "step", "ramp"}, Reps: 5, Disturbed: 0.9,
		Timeline: [3]time.Duration{time.Minute, 2 * time.Minute, time.Minute},
		Targets:  targets{Objective: duration(11900 * time.Microsecond), Commits: 473},
	}
	return o
}

func TestGridBlocksRunGABeforeWhatItFeeds(t *testing.T) {
	for seed := range uint64(30) {
		o := gridPlan()
		o.Seed = seed
		m, err := buildPlan(o)
		require.NoError(t, err)
		require.Len(t, m.Runs, 120)
		seen := map[string]bool{}
		for i, r := range m.Runs {
			require.Equal(t, i/24+1, r.Rep, "a block finishes before the next begins")
			require.False(t, seen[r.ID])
			seen[r.ID] = true
			if r.Source != "" {
				require.True(t, seen[r.Source], "seed %d: %s before %s", seed, r.ID, r.Source)
			}
			require.Equal(t, r.Tuner != "" && r.Tuner != "null", r.Targets != nil)
		}
	}
}

func TestGridConditionsAreValidSchedules(t *testing.T) {
	m, err := buildPlan(gridPlan())
	require.NoError(t, err)
	want := map[string][]string{
		"steady": {"2500", "2500"},
		"step":   {"9000", "2500"},
	}
	for _, r := range m.Runs {
		require.Equal(t, 4*time.Minute, time.Duration(r.Duration))
		require.EqualValues(t, 2500, r.Rate)
		steps, err := bench.ParseSchedule(r.Schedule)
		require.NoError(t, err)
		require.Equal(t, time.Minute, steps[0].At)
		last := steps[len(steps)-1]
		require.Equal(t, 3*time.Minute, last.At)
		require.Equal(t, "2500", last.Value)
		if r.Condition == "ramp" {
			require.Len(t, steps, 25)
			require.Equal(t, 5*time.Second, steps[1].At-steps[0].At)
			require.Equal(t, "9000", steps[23].Value)
			continue
		}
		require.Equal(t, want[r.Condition], []string{steps[0].Value, last.Value})
	}
}

func TestGridRefusesWhatItCannotRun(t *testing.T) {
	for want, change := range map[string]func(*planOptions){
		"add GA":           func(o *planOptions) { o.Grid.Arms = []string{"S", "F"} },
		"--targets-from":   func(o *planOptions) { o.Grid.Targets = targets{} },
		"arm \"O\"":        func(o *planOptions) { o.Grid.Arms = []string{"O"} },
		"condition \"net":  func(o *planOptions) { o.Grid.Conditions = []string{"netem"} },
		"cannot share":     func(o *planOptions) { o.Stages = []string{"0b", "grid"} },
		"needs the capaci": func(o *planOptions) { o.Capacity = 0 },
	} {
		o := gridPlan()
		change(&o)
		_, err := buildPlan(o)
		require.ErrorContains(t, err, want)
	}
}

const tunerHeader = "wall_ns,metrics_ns,state,decision,wait_ns,bytes,best_wait_ns,best_bytes,update_error\n"

// fakeGA writes a finished GA run whose measured window began 100 ms after its series clock, with one tuner row per line; %d takes a time on the measure clock.
func fakeGA(t *testing.T, campaign, id string, rows ...string) {
	t.Helper()
	origin := time.Unix(1_800_000_000, 0).UTC()
	dir := filepath.Join(campaign, id)
	bench := filepath.Join(dir, "bench", "bench-1")
	require.NoError(t, result.WriteResult(bench, result.Result{
		Version: result.CurrentVersion, RunID: id, Mode: "produce", Complete: true, StartedAt: origin,
		Events: []result.EventView{{T: 60.1, At: "1m0s", Key: "rate", Value: "9000"}},
	}))
	w, err := result.OpenSeries(bench)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	text := tunerHeader
	for _, row := range rows {
		at, rest, _ := strings.Cut(row, "|")
		d, err := time.ParseDuration(at)
		require.NoError(t, err)
		text += fmt.Sprintf("%d,2000000,%s\n", origin.Add(100*time.Millisecond+d-2*time.Millisecond).UnixNano(), rest)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tuner.csv"), []byte(text), 0o644))
}

// gridRun finds one planned run of repetition 1 under step.
func gridRun(t *testing.T, arm string) run {
	t.Helper()
	o := gridPlan()
	o.Grid.Arms = append(o.Grid.Arms, "W", "GC", "RS", "SB")
	m, err := buildPlan(o)
	require.NoError(t, err)
	i := slices.IndexFunc(m.Runs, func(r run) bool { return r.ID == gridID("step", arm, 1) })
	require.GreaterOrEqual(t, i, 0)
	return m.Runs[i]
}

func TestFrozenAndReplayComeFromGA(t *testing.T) {
	campaign := t.TempDir()
	f, r := gridRun(t, "F"), gridRun(t, "R")
	_, err := resolve(campaign, f)
	require.ErrorContains(t, err, "needs grid-step-GA-r01")

	fakeGA(t, campaign, f.Source,
		"1.5s|adapt,apply:particle,500000,4194304,,,",
		"4.5s|adapt,hold,500000,4194304,,,",
		"60s|adapt,apply:particle,2000000,65536,500000,4194304,",
		"64s|adapt,apply:particle,9000000,65536,500000,4194304,refused",
		"179s|adapt,apply:particle,3000000,65536,2000000,65536,",
		"181s|adapt,apply:particle,3000000,16384,7000000,16384,",
		"239s|adapt,hold,3000000,16384,7000000,16384,",
		"241s|adapt,apply:particle,1000000,16384,7000000,16384,",
		"243s|error,none,,,,,gone",
	)
	got, err := resolve(campaign, f)
	require.NoError(t, err)
	require.Equal(t, point{2 * time.Millisecond, 64 << 10}, point{time.Duration(got.Wait), got.Bytes}, "the best known when the disturbance ends, not later")
	require.Equal(t, f.Schedule, got.Schedule)

	got, err = resolve(campaign, r)
	require.NoError(t, err)
	require.Equal(t, r.Wait, got.Wait, "a replay starts where GA started")
	require.Equal(t, strings.Join([]string{
		"1.5s:max_flush_wait=500us",
		"1m0s:rate=9000", "1m0s:max_flush_wait=2ms", "1m0s:max_flush_bytes=65536",
		"2m59s:max_flush_wait=3ms",
		"3m0s:rate=2500",
		"3m1s:max_flush_bytes=16384",
	}, ","), got.Schedule)
	_, err = bench.ParseSchedule(got.Schedule)
	require.NoError(t, err)
}

func TestReplayRefusesAnUnfinishedTuner(t *testing.T) {
	campaign := t.TempDir()
	r := gridRun(t, "R")
	fakeGA(t, campaign, r.Source, "2s|adapt,apply:particle,500000,4194304,,,", "100s|adapt,hold,500000,4194304,500000,4194304,")
	_, err := resolve(campaign, r)
	require.ErrorContains(t, err, "stops before")

	require.NoError(t, writeRecord(filepath.Join(campaign, r.Source), record{TunerError: "exit status 1"}))
	require.False(t, complete(filepath.Join(campaign, r.Source)), "a run whose tuner failed is run again")
}

func TestTunerArgsCarryTheTargets(t *testing.T) {
	args := strings.Join(tunerArgs(gridRun(t, "GA"), "tcp://127.0.0.1:1", "dir"), " ")
	require.Contains(t, args, "--policy ga")
	require.Contains(t, args, "--objective 11.9ms --commit-target 473.000 --seed 1")
	require.NotContains(t, strings.Join(tunerArgs(gridRun(t, "N"), "tcp://127.0.0.1:1", "dir"), " "), "--objective")
}

func TestEveryTunerArmGetsItsPolicy(t *testing.T) {
	for arm, policy := range map[string]string{"GA": "ga", "GC": "gc", "RS": "rs", "SB": "sb", "GT": "gt", "LA": "la", "LT": "lt"} {
		args := strings.Join(tunerArgs(gridRun(t, arm), "tcp://127.0.0.1:1", "dir"), " ")
		require.Contains(t, args, "--policy "+policy+" ")
		require.Contains(t, args, "--objective 11.9ms")
	}
}

func TestFixedRivalHoldsTheWitnessWithoutATuner(t *testing.T) {
	w, s := gridRun(t, "W"), gridRun(t, "S")
	require.Equal(t, point{10 * time.Millisecond, 64 << 10}, point{time.Duration(w.Wait), w.Bytes})
	require.Equal(t, s.Schedule, w.Schedule, "the same load as every other arm")
	require.Empty(t, w.Tuner)
	require.Nil(t, w.Targets)
	require.Equal(t, uint64(1), gridRun(t, "RS").TunerSeed, "random search starts from GA's draws")
	require.Equal(t, gridRun(t, "GA").TunerSeed, gridRun(t, "RS").TunerSeed)
}

func TestTargetsFromPhase0(t *testing.T) {
	const dir = "../runs/phase0"
	if found, _ := filepath.Glob(dir + "/0b-S-*"); len(found) == 0 {
		t.Skip("unpack results/phase0-runs.tar.gz into runs/ to check against it")
	}
	got, err := readTargets(dir)
	require.NoError(t, err)
	t.Logf("objective %s, commit target %.1f", time.Duration(got.Objective), got.Commits)
	require.InDelta(t, 11.9, time.Duration(got.Objective).Seconds()*1000, 0.1, "EXPERIMENT.md §9")
}
