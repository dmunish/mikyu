package main

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dmunish/mikyu/internal/bench/result"
)

// p99s are one load-check run's per-second p99s after the warm-up, in milliseconds.
type p99s func(second int) float64

func flat(v float64) p99s { return func(int) float64 { return v } }

// fakeCheck writes a finished load check over loads 0.9 and 0.95; short is the share the witness delivers at each load.
func fakeCheck(t *testing.T, s, w map[float64][]p99s, short map[float64]float64) string {
	t.Helper()
	campaign := t.TempDir()
	o := fullPlan()
	o.Stages, o.LoadReps, o.LoadWin, o.Warmup = []string{"load"}, 2, time.Minute, 5*time.Second
	m, err := buildPlan(o)
	require.NoError(t, err)
	require.Len(t, m.Runs, 8, "2 loads × 2 settings × 2 reps")
	require.NoError(t, writeManifest(campaign, m))
	for _, r := range m.Runs {
		p, share := s, 1.0
		if r.Arm == "W" {
			p, share = w, short[r.Load]
		}
		bench := filepath.Join(campaign, r.ID, "bench", "bench-1")
		require.NoError(t, result.WriteResult(bench, result.Result{Version: result.CurrentVersion, RunID: r.ID, Mode: "produce", Complete: true}))
		out, err := result.OpenSeries(bench)
		require.NoError(t, err)
		for sec := 1; sec <= 60; sec++ {
			row := result.NewRow(float64(sec), "measure")
			v := 500.0 // the warm-up is slow and must not count
			if sec > 5 {
				v = p[r.Load][r.Rep-1](sec)
			}
			row.Set(result.ColOfferedRate, float64(r.Rate))
			row.Set(result.ColProduceRate, float64(r.Rate)*share)
			row.Set(result.ColProduceSamples, 100)
			row.Set(result.ColProduceP99, v*1e6)
			require.NoError(t, out.Append(row))
		}
		require.NoError(t, out.Close())
	}
	return campaign
}

func TestPickLoad(t *testing.T) {
	both := func(a, b float64) []p99s { return []p99s{flat(a), flat(b)} }
	full := map[float64]float64{0.9: 1, 0.95: 1}
	stall := func(second int) float64 {
		if second == 30 {
			return 2000
		}
		return 9
	}
	for name, tc := range map[string]struct {
		s, w  map[float64][]p99s
		short map[float64]float64
		want  float64
		says  string
	}{
		"the lightest load that fits":       {map[float64][]p99s{0.9: both(13, 14), 0.95: both(16, 17)}, map[float64][]p99s{0.9: both(8, 9), 0.95: both(9, 9)}, full, 0.9, "fits"},
		"one S run within the margin":       {map[float64][]p99s{0.9: both(13, 11.9), 0.95: both(16, 17)}, map[float64][]p99s{0.9: both(8, 9), 0.95: both(9, 9)}, full, 0.95, "too light"},
		"nothing works at the heavier load": {map[float64][]p99s{0.9: both(11, 11), 0.95: both(16, 17)}, map[float64][]p99s{0.9: both(8, 9), 0.95: both(9, 10.5)}, full, 0, "too heavy"},
		"fast only because it drops load":   {map[float64][]p99s{0.9: both(11, 11), 0.95: both(16, 17)}, map[float64][]p99s{0.9: both(8, 9), 0.95: both(9, 9)}, map[float64]float64{0.9: 1, 0.95: 0.9}, 0, "delivering 90.0 %"},
		"one stall doesn't make S miss":     {map[float64][]p99s{0.9: {stall, stall}, 0.95: {stall, stall}}, map[float64][]p99s{0.9: both(8, 9), 0.95: both(9, 9)}, full, 0, "too light"},
	} {
		t.Run(name, func(t *testing.T) {
			got, report, err := pickLoad(fakeCheck(t, tc.s, tc.w, tc.short), 10*time.Millisecond)
			require.Contains(t, report, tc.says)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.want == 0, err != nil)
		})
	}
}

func TestPickLoadRefusesAnUnfinishedCheck(t *testing.T) {
	campaign := t.TempDir()
	o := fullPlan()
	o.Stages, o.LoadReps = []string{"load"}, 2
	m, err := buildPlan(o)
	require.NoError(t, err)
	require.NoError(t, writeManifest(campaign, m))
	_, _, err = pickLoad(campaign, 10*time.Millisecond)
	require.ErrorContains(t, err, "has not completed")

	empty := t.TempDir()
	require.NoError(t, writeManifest(empty, manifest{}))
	_, _, err = pickLoad(empty, 10*time.Millisecond)
	require.ErrorContains(t, err, "no load-check runs")
}

func TestPhase0RunsReadAsTheLoadCheckWould(t *testing.T) {
	const dir = "../runs/phase0"
	for id, meets := range map[string]bool{"0c-l090-w10ms-b4096K-r01": false, "0c-l090-w10ms-b64K-r01": true} {
		if _, ok := benchRun(filepath.Join(dir, id)); !ok {
			t.Skip("unpack results/phase0-runs.tar.gz into runs/ to check against it")
		}
		got, err := readLoad(dir, run{ID: id, Warmup: duration(5 * time.Second)})
		require.NoError(t, err)
		t.Logf("%s: p99 %s, median second %s, delivered %.3f", id, ms(got.P99), ms(got.Median), got.Delivered)
		require.Equal(t, meets, got.P99 <= 11900*time.Microsecond)
	}
}
