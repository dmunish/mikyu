package main

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/dmunish/mikyu/internal/bench/result"
)

// checkLoads are the disturbed loads the load check tries, lightest first.
var checkLoads = []float64{0.9, 0.95}

// witness is the setting that shows a load can still be served: Phase 0's cheapest one within the objective at 0.9·C.
var witness = point{10 * time.Millisecond, 64 << 10}

const (
	missMargin     = 0.20 // δ_noise: how far over the objective S must be, as in the pilot's first gate
	checkDelivered = 0.95 // the share of the offered load the witness must deliver
)

// loadRuns plans the load check: the static default and the witness at every candidate load.
func loadRuns(base run, o planOptions) []run {
	var out []run
	for _, load := range checkLoads {
		for arm, p := range map[string]point{"S": {static.Wait, static.Bytes}, "W": witness} {
			for rep := 1; rep <= o.LoadReps; rep++ {
				r := base
				r.Stage, r.Arm, r.Load, r.Rate, r.Rep = "load", arm, load, rateFor(load, o.Capacity), rep
				r.Duration, r.Warmup = duration(o.LoadWin), duration(o.Warmup)
				r.Wait, r.Bytes = duration(p.Wait), p.Bytes
				r.ID = fmt.Sprintf("load-l%03d-%s-r%02d", pct(load), arm, rep)
				out = append(out, r)
			}
		}
	}
	slices.SortFunc(out, func(a, b run) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// loadReading is what one load-check run showed after its warm-up.
type loadReading struct {
	P99       time.Duration // sample-weighted mean of the per-second p99s
	Median    time.Duration // the median second's p99
	Delivered float64       // share of the offered load
}

// pickLoad returns the lightest load of a finished load check at which every S run misses the objective by missMargin and every witness run meets it. The report has one line per load either way.
func pickLoad(dir string, objective time.Duration) (float64, string, error) {
	m, err := readManifest(dir)
	if err != nil {
		return 0, "", err
	}
	byLoad := map[float64]map[string][]loadReading{}
	for _, r := range m.Runs {
		if r.Stage != "load" {
			continue
		}
		got, err := readLoad(dir, r)
		if err != nil {
			return 0, "", fmt.Errorf("%s: %w", r.ID, err)
		}
		if byLoad[r.Load] == nil {
			byLoad[r.Load] = map[string][]loadReading{}
		}
		byLoad[r.Load][r.Arm] = append(byLoad[r.Load][r.Arm], got)
	}
	var loads []float64
	for load, arms := range byLoad {
		if len(arms["S"]) == 0 || len(arms["W"]) == 0 {
			return 0, "", fmt.Errorf("load %g·C lacks runs of S or of the witness", load)
		}
		loads = append(loads, load)
	}
	if len(loads) == 0 {
		return 0, "", fmt.Errorf("%s has no load-check runs (plan --stages load)", dir)
	}
	slices.Sort(loads)
	var report strings.Builder
	picked := 0.0
	for _, load := range loads {
		misses, serves := true, true
		fmt.Fprintf(&report, "load %g·C, objective %s:", load, objective)
		for _, s := range byLoad[load]["S"] {
			misses = misses && s.P99.Seconds() > objective.Seconds()*(1+missMargin) && s.Median > objective
			fmt.Fprintf(&report, " S %s (median second %s);", ms(s.P99), ms(s.Median))
		}
		for _, w := range byLoad[load]["W"] {
			serves = serves && w.P99 <= objective && w.Delivered >= checkDelivered
			fmt.Fprintf(&report, " %s %s delivering %.1f %%;", witness.key(), ms(w.P99), 100*w.Delivered)
		}
		verdict := "fits"
		switch {
		case !misses:
			verdict = fmt.Sprintf("too light: S doesn't miss by %.0f %%", 100*missMargin)
		case !serves:
			verdict = "too heavy: the other setting doesn't hold the objective either"
		case picked == 0:
			picked = load
		}
		fmt.Fprintf(&report, " -> %s\n", verdict)
	}
	if picked == 0 {
		return 0, report.String(), fmt.Errorf("no tried load both hurts S and leaves a setting that works")
	}
	return picked, report.String(), nil
}

// readLoad reads one finished load-check run.
func readLoad(dir string, r run) (loadReading, error) {
	runDir := filepath.Join(dir, r.ID)
	if !complete(runDir) {
		return loadReading{}, fmt.Errorf("has not completed")
	}
	benchDir, _ := benchRun(runDir)
	rows, err := result.ReadSeries(benchDir)
	if err != nil {
		return loadReading{}, err
	}
	var weighted, samples, sent, got float64
	var p99s []float64
	for _, row := range rows {
		if row.Phase != "measure" || row.T <= time.Duration(r.Warmup).Seconds() {
			continue
		}
		if v, ok := row.Get(result.ColOfferedRate); ok {
			sent += v
		}
		if v, ok := row.Get(result.ColProduceRate); ok {
			got += v
		}
		p99, ok := row.Get(result.ColProduceP99)
		n, _ := row.Get(result.ColProduceSamples)
		if ok && n > 0 {
			weighted, samples, p99s = weighted+p99*n, samples+n, append(p99s, p99)
		}
	}
	if len(p99s) == 0 || sent == 0 {
		return loadReading{}, fmt.Errorf("has no latency readings")
	}
	return loadReading{time.Duration(weighted / samples), time.Duration(median(p99s)), got / sent}, nil
}

// ms renders a latency for people.
func ms(d time.Duration) string { return fmt.Sprintf("%.1f ms", d.Seconds()*1000) }
