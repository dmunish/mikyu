package main

import (
	"context"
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

func fullPlan() planOptions {
	return planOptions{
		Stages: []string{"0b", "0c", "cache", "0d"}, Capacity: 10_000, Seed: 1,
		Workers: 32, Batch: 8, MsgSize: 1024,
		CapacityReps: 3, NoiseReps: 10, NullReps: 5, LandscapeReps: 1, CacheReps: 3, AtlasReps: 3,
		LandscapeWin: time.Minute,
	}
}

func TestPlanSizesMatchExperiment(t *testing.T) {
	m, err := buildPlan(fullPlan())
	require.NoError(t, err)
	count := map[string]int{}
	ids := map[string]bool{}
	for _, r := range m.Runs {
		count[r.Stage]++
		require.False(t, ids[r.ID], "duplicate id %s", r.ID)
		ids[r.ID] = true
		require.NotContains(t, r.ID, "µ")
	}
	require.Equal(t, 15, count["0b"])
	require.Equal(t, 160, count["0c"], "8 waits × 4 byte sizes × 5 loads")
	require.Equal(t, 9, count["cache"])
	require.Equal(t, 84, count["0d"], "14 transitions × 2 loads × 3 reps")

	coarse := fullPlan()
	coarse.Stages, coarse.Coarse = []string{"0c"}, true
	m, err = buildPlan(coarse)
	require.NoError(t, err)
	require.Len(t, m.Runs, 48)
}

func TestPlanInterleavesDeterministically(t *testing.T) {
	a, err := buildPlan(fullPlan())
	require.NoError(t, err)
	b, err := buildPlan(fullPlan())
	require.NoError(t, err)
	require.Equal(t, a.Runs, b.Runs, "one seed, one order")
	require.NotEqual(t, a.Runs[0].Stage+a.Runs[1].Stage+a.Runs[2].Stage+a.Runs[3].Stage, "0b0b0b0b", "stages are interleaved, not blocked")
}

func TestPlanNeedsCapacityAfter0a(t *testing.T) {
	o := fullPlan()
	o.Capacity = 0
	_, err := buildPlan(o)
	require.ErrorContains(t, err, "capacity")

	o.Stages = []string{"0a"}
	m, err := buildPlan(o)
	require.NoError(t, err)
	require.Len(t, m.Runs, 3)
	require.Zero(t, m.Runs[0].Rate, "capacity is measured closed loop")
}

func TestAtlasSchedulesParseAsBenchSchedules(t *testing.T) {
	m, err := buildPlan(fullPlan())
	require.NoError(t, err)
	for _, r := range m.Runs {
		if r.Stage != "0d" {
			continue
		}
		steps, err := bench.ParseSchedule(r.Schedule)
		require.NoError(t, err, r.ID)
		require.NotEmpty(t, steps, r.ID)
		for _, s := range steps {
			require.Equal(t, time.Duration(r.SwitchAt), s.At, r.ID)
		}
	}
}

func TestBenchArgsCarryTheRun(t *testing.T) {
	r := run{Mode: "produce", Rate: 5000, Workers: 32, Batch: 8, MsgSize: 1024, Duration: duration(time.Minute),
		Wait: duration(200 * time.Microsecond), Bytes: 64 << 10, Schedule: "30s:max_flush_wait=5ms"}
	args := strings.Join(benchArgs(r, "tcp://127.0.0.1:1", "out"), " ")
	for _, want := range []string{"--access remote", "--durability sync", "--max-flush-wait 200us", "--max-flush-bytes 65536", "--rate 5000", "--schedule 30s:max_flush_wait=5ms"} {
		require.Contains(t, args, want)
	}
	require.NotContains(t, strings.Join(benchArgs(run{Mode: "produce", Duration: duration(time.Minute)}, "t", "o"), " "), "--rate", "closed loop sends no rate")
}

func TestManifestRoundTripsAndRefusesOverwrite(t *testing.T) {
	dir := t.TempDir()
	m, err := buildPlan(fullPlan())
	require.NoError(t, err)
	require.NoError(t, writeManifest(dir, m))
	require.Error(t, writeManifest(dir, m))
	back, err := readManifest(dir)
	require.NoError(t, err)
	require.Equal(t, m.Runs, back.Runs)
}

func TestDryRunTouchesNothing(t *testing.T) {
	dir := t.TempDir()
	o := fullPlan()
	o.Stages = []string{"0b"}
	m, err := buildPlan(o)
	require.NoError(t, err)
	require.NoError(t, writeManifest(dir, m))
	var lines []string
	err = executeCampaign(context.Background(), execOptions{
		Campaign: dir, Mikyu: "mikyu", Tuner: "tuner", DataRoot: filepath.Join(dir, "data"), DryRun: true,
		Log: func(format string, a ...any) { lines = append(lines, format) },
	})
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(dir, "data"))
	require.True(t, os.IsNotExist(err))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "only the manifest")
}

// fakeRun writes a complete envelope that delivered r.Rate messages/s.
func fakeRun(t *testing.T, campaign string, r run) {
	t.Helper()
	dir := filepath.Join(campaign, r.ID, "bench", "bench-1")
	require.NoError(t, result.WriteResult(dir, result.Result{
		Version: result.CurrentVersion, RunID: r.ID, Mode: r.Mode, Complete: true,
		Metrics: &result.MetricsView{Producers: &result.SideView{ThroughputMsgs: float64(r.Rate)}},
	}))
	w, err := result.OpenSeries(dir)
	require.NoError(t, err)
	require.NoError(t, w.Close())
}

func TestCapacityIsMedianOfCompleted0aRuns(t *testing.T) {
	campaign := t.TempDir()
	var runs []run
	for i, rate := range []int64{9000, 7000, 8000} {
		runs = append(runs, run{ID: "0a-closed-r0" + string(rune('1'+i)), Stage: "0a", Mode: "produce", Rate: rate})
	}
	runs = append(runs, run{ID: "0a-closed-r04", Stage: "0a", Mode: "produce"})
	require.NoError(t, writeManifest(campaign, manifest{Runs: runs}))
	for _, r := range runs[:3] {
		fakeRun(t, campaign, r)
	}
	c, err := readCapacity(campaign)
	require.NoError(t, err)
	require.Equal(t, 8000.0, c, "the unfinished fourth run does not count")

	_, err = readCapacity(t.TempDir())
	require.Error(t, err)
}

func TestPlanConfirmsOnlyNamedCellsAndAxes(t *testing.T) {
	o := fullPlan()
	o.Stages, o.LandscapeWin, o.Warmup, o.LandscapeReps = []string{"0c", "0d"}, 30*time.Second, 5*time.Second, 3
	o.Cells = []string{"0.5/10ms/64K", "0.9/50ms/4096K"}
	o.AtlasAxes = []string{"wait-far"}
	m, err := buildPlan(o)
	require.NoError(t, err)
	count := map[string]int{}
	for _, r := range m.Runs {
		count[r.Stage]++
		if r.Stage == "0c" {
			require.Equal(t, 30*time.Second, time.Duration(r.Duration))
			require.Equal(t, 5*time.Second, time.Duration(r.Warmup))
		}
	}
	require.Equal(t, 6, count["0c"], "2 cells × 3 reps")
	require.Equal(t, 12, count["0d"], "wait-far both ways × 2 loads × 3 reps")
}

func TestTunerFollowsTheBenchItRunsBeside(t *testing.T) {
	dir := t.TempDir()
	r := run{ID: "0b-N-r01", Mode: "produce", Tuner: "null"}
	fakeRun(t, filepath.Dir(dir), run{ID: filepath.Base(dir), Mode: "produce"})
	args := tunerArgs(r, "tcp://127.0.0.1:1", dir)
	i := slices.Index(args, "--series")
	require.Positive(t, i)
	paths, err := filepath.Glob(args[i+1])
	require.NoError(t, err)
	require.Len(t, paths, 1, "the glob finds the bench's one run directory")
}

func TestMapHoldsEverySettingAtTheGridsLoads(t *testing.T) {
	o := fullPlan()
	o.Stages, o.LandscapeWin = []string{"map"}, 20*time.Second
	_, err := buildPlan(o)
	require.ErrorContains(t, err, "disturbed load")

	o.Grid.Disturbed = 0.95
	m, err := buildPlan(o)
	require.NoError(t, err)
	require.Equal(t, 0.95, m.Disturbed)
	count := map[int64]int{}
	for _, r := range m.Runs {
		require.Equal(t, "0c", r.Stage)
		count[r.Rate]++
	}
	require.Equal(t, map[int64]int{2500: 20, 9500: 32}, count)
	again, err := buildPlan(o)
	require.NoError(t, err)
	require.Equal(t, m.Runs, again.Runs)
}

func TestCellsTakeAnyLoadSettingAndWorkload(t *testing.T) {
	o := fullPlan()
	o.Stages, o.Cells, o.LandscapeReps, o.MsgSize, o.Workers = []string{"0c"}, []string{"1.3/10ms/64K", "0.95/3ms/100K"}, 2, 128, 4
	m, err := buildPlan(o)
	require.NoError(t, err)
	require.Len(t, m.Runs, 4)
	ids := map[string]bool{}
	for _, r := range m.Runs {
		ids[r.ID] = true
		require.Equal(t, rateFor(r.Load, o.Capacity), r.Rate)
		require.Equal(t, 128, r.MsgSize)
		require.Equal(t, 4, r.Workers)
	}
	require.Len(t, ids, 4)
	require.True(t, ids["0c-l130-w10ms-b64K-r02"])
	for _, bad := range []string{"1.3/10ms", "x/10ms/64K", "1/10/64K", "1/10ms/64", "0/10ms/64K", "NaN/10ms/64K"} {
		o.Cells = []string{bad}
		_, err := buildPlan(o)
		require.ErrorContains(t, err, "is not load/wait/bytes", bad)
	}
}
