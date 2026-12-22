package main

import (
	"cmp"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dmunish/mikyu/internal/bench/result"
)

// coverageSlack is how early a tuner's record may end before its run's window does; ticks are 2 s apart.
const coverageSlack = 5 * time.Second

// tick is one control interval of a finished tuner run, on the bench's measure clock.
type tick struct {
	At      time.Duration // when the interval's decision was applied
	Setting point         // the setting in force after it
	Best    point         // the best setting the tuner knew; zero before its first score
	Applied bool
}

// resolve fills in a run that depends on another one's record: F holds GA's best setting at the end of the disturbance, R replays GA's moves.
func resolve(campaign string, r run) (run, error) {
	if r.Source == "" {
		return r, nil
	}
	dir := filepath.Join(campaign, r.Source)
	if !complete(dir) {
		return r, fmt.Errorf("needs %s, which has not completed", r.Source)
	}
	ticks, err := readTrajectory(dir, time.Duration(r.Duration))
	if err != nil {
		return r, fmt.Errorf("%s: %w", r.Source, err)
	}
	switch r.Arm {
	case "F":
		best := bestAt(ticks, time.Duration(r.RecoverAt))
		if best == (point{}) {
			return r, fmt.Errorf("%s had scored nothing by %s", r.Source, time.Duration(r.RecoverAt))
		}
		r.Wait, r.Bytes = duration(best.Wait), best.Bytes
	case "R":
		r.Schedule, err = replaySchedule(r, ticks)
	default:
		return r, fmt.Errorf("arm %s does not take a source", r.Arm)
	}
	return r, err
}

// readTrajectory reads dir/tuner.csv onto the measure clock, refusing a record that stops before the window does.
func readTrajectory(dir string, window time.Duration) ([]tick, error) {
	start, err := measureStart(dir)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(dir, "tuner.csv"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("tuner.csv is empty")
	}
	col := map[string]int{}
	for i, name := range records[0] {
		col[name] = i
	}
	for _, name := range []string{"wall_ns", "metrics_ns", "state", "decision", "wait_ns", "bytes", "best_wait_ns", "best_bytes", "update_error"} {
		if _, ok := col[name]; !ok {
			return nil, fmt.Errorf("tuner.csv has no %s column", name)
		}
	}
	var out []tick
	for i, rec := range records[1:] {
		if rec[col["state"]] == "error" {
			continue
		}
		var bad error
		num := func(name string) int64 {
			text := rec[col[name]]
			if text == "" {
				return 0
			}
			v, err := strconv.ParseInt(text, 10, 64)
			if err != nil {
				bad = fmt.Errorf("tuner.csv line %d, %s: %w", i+2, name, err)
			}
			return v
		}
		t := tick{
			At:      time.Unix(0, num("wall_ns")+num("metrics_ns")).Sub(start),
			Setting: point{time.Duration(num("wait_ns")), num("bytes")},
			Best:    point{time.Duration(num("best_wait_ns")), num("best_bytes")},
			Applied: strings.HasPrefix(rec[col["decision"]], "apply:") && rec[col["update_error"]] == "",
		}
		if bad != nil {
			return nil, bad
		}
		out = append(out, t)
	}
	if len(out) == 0 || out[len(out)-1].At < window-coverageSlack {
		return nil, fmt.Errorf("the tuner's record stops before the %s window does", window)
	}
	return out, nil
}

// measureStart is when a run's measured window began: the series clock's zero plus the lag its first scheduled step shows.
func measureStart(dir string) (time.Time, error) {
	benchDir, ok := benchRun(dir)
	if !ok {
		return time.Time{}, result.ErrNotARun
	}
	res, err := result.ReadResult(benchDir)
	if err != nil {
		return time.Time{}, err
	}
	if len(res.Events) == 0 {
		return time.Time{}, fmt.Errorf("the run applied no scheduled step to fix its clock by")
	}
	at, err := time.ParseDuration(res.Events[0].At)
	if err != nil {
		return time.Time{}, err
	}
	return res.StartedAt.Add(time.Duration(res.Events[0].T*float64(time.Second)) - at), nil
}

// bestAt is the best setting known at t.
func bestAt(ticks []tick, t time.Duration) point {
	var best point
	for _, k := range ticks {
		if k.At <= t {
			best = k.Best
		}
	}
	return best
}

// replaySchedule merges a trajectory's moves into the condition's load steps. A move of both knobs becomes two steps at one instant.
func replaySchedule(r run, ticks []tick) (string, error) {
	type entry struct {
		at   time.Duration
		text string
	}
	var steps []entry
	for text := range strings.SplitSeq(r.Schedule, ",") {
		at, _, _ := strings.Cut(text, ":")
		d, err := time.ParseDuration(at)
		if err != nil {
			return "", fmt.Errorf("schedule %q: %w", r.Schedule, err)
		}
		steps = append(steps, entry{d, text})
	}
	cur := point{time.Duration(r.Wait), r.Bytes}
	for _, k := range ticks {
		at := max(k.At, 0).Round(time.Millisecond)
		if !k.Applied || at >= time.Duration(r.Duration) {
			continue
		}
		if k.Setting.Wait != cur.Wait {
			steps = append(steps, entry{at, fmt.Sprintf("%s:max_flush_wait=%s", at, goDur(k.Setting.Wait))})
		}
		if k.Setting.Bytes != cur.Bytes {
			steps = append(steps, entry{at, fmt.Sprintf("%s:max_flush_bytes=%d", at, k.Setting.Bytes)})
		}
		cur = k.Setting
	}
	slices.SortStableFunc(steps, func(a, b entry) int { return cmp.Compare(a.at, b.at) })
	texts := make([]string, len(steps))
	for i, s := range steps {
		texts[i] = s.text
	}
	return strings.Join(texts, ","), nil
}
