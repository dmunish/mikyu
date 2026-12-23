package main

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// run is one bench invocation of a campaign, fully resolved so the manifest alone reproduces it.
type run struct {
	ID       string   `json:"id"`
	Stage    string   `json:"stage"` // 0a, 0b, 0c, cache, 0d, load, grid
	Arm      string   `json:"arm,omitempty"`
	Mode     string   `json:"mode"` // produce or mix
	Load     float64  `json:"load"` // fraction of capacity; 0 is closed loop
	Rate     int64    `json:"rate"` // offered messages/s; 0 is closed loop
	Workers  int      `json:"workers"`
	Batch    int      `json:"batch"`
	MsgSize  int      `json:"msg_size"`
	Duration duration `json:"duration"`
	Wait     duration `json:"max_flush_wait"`
	Bytes    int64    `json:"max_flush_bytes"`
	Cache    int64    `json:"max_cache,omitempty"`
	RollAge  duration `json:"max_segment_age,omitempty"`
	Schedule string   `json:"schedule,omitempty"`
	SwitchAt duration `json:"switch_at,omitempty"` // 0d: when the schedule moves a to b
	From     string   `json:"from,omitempty"`      // 0d: the transition's endpoints, for pairing a→b with b→a
	To       string   `json:"to,omitempty"`
	Tuner    string   `json:"tuner,omitempty"`  // tuner policy run beside the bench; empty runs none
	Warmup   duration `json:"warmup,omitempty"` // seconds at the start of the measure window that analysis discards
	Rep      int      `json:"rep"`

	Condition string   `json:"condition,omitempty"`  // grid: steady, step or ramp
	DisturbAt duration `json:"disturb_at,omitempty"` // grid: the disturbed window
	RecoverAt duration `json:"recover_at,omitempty"`
	Source    string   `json:"source,omitempty"`  // grid: the GA run that F or R is built from; its real setting or schedule is in driver.json's bench_args
	Targets   *targets `json:"targets,omitempty"` // grid: what the run's tuner aims at
	TunerSeed uint64   `json:"tuner_seed,omitempty"`
}

// manifest is a campaign: its runs in execution order and how they were drawn.
type manifest struct {
	Created  time.Time `json:"created"`
	Seed     uint64    `json:"seed"`
	Capacity float64   `json:"capacity,omitempty"` // messages/s that loads are fractions of
	Stages   []string  `json:"stages"`
	Runs     []run     `json:"runs"`

	Disturbed float64 `json:"disturbed_load,omitempty"` // grid and map: the load of the step, as a fraction of capacity
}

// duration is a time.Duration that reads and writes as Go duration text.
type duration time.Duration

func (d duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

func (d *duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	*d = duration(v)
	return err
}

// planOptions are the knobs of a campaign that are not fixed by EXPERIMENT.md §5.
type planOptions struct {
	Stages        []string
	Capacity      float64
	Seed          uint64
	Workers       int
	Batch         int
	MsgSize       int
	CapacityReps  int
	NoiseReps     int
	NullReps      int
	LandscapeReps int
	AtlasReps     int
	CacheReps     int
	Coarse        bool
	LandscapeWin  time.Duration // 0c and cache run length
	Warmup        time.Duration // discarded by analysis at the start of every run
	Cells         []string      // 0c: exactly these load/wait/bytes cells instead of the landscape's, e.g. 0.5/10ms/64K
	AtlasAxes     []string      // 0d: only these transition axes; empty is all
	LoadReps      int           // load check: repetitions per load and setting
	LoadWin       time.Duration // load check: run length
	Grid          gridOptions
}

// static is arm S: the bench defaults EXPERIMENT.md §6 names.
var static = struct {
	Wait  time.Duration
	Bytes int64
}{10 * time.Millisecond, 4 << 20}

// Landscape axes, EXPERIMENT.md §5 0c, and the coarse first pass.
var (
	landscapeWaits = []time.Duration{200 * time.Microsecond, 500 * time.Microsecond, time.Millisecond, 2 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 50 * time.Millisecond}
	landscapeBytes = []int64{16 << 10, 64 << 10, 256 << 10, 4 << 20}
	landscapeLoads = []float64{0.1, 0.25, 0.5, 0.75, 0.9}
	coarseWaits    = []time.Duration{500 * time.Microsecond, 2 * time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond}
	coarseLoads    = []float64{0.25, 0.5, 0.9}
	// The map sets waits closer together near the cliff, which only the disturbed load has.
	quietMapWaits  = []time.Duration{500 * time.Microsecond, 2 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 50 * time.Millisecond}
	mapWaits       = []time.Duration{500 * time.Microsecond, 2 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 14 * time.Millisecond, 20 * time.Millisecond, 28 * time.Millisecond, 50 * time.Millisecond}
	cacheSizes     = []int64{32 << 20, 128 << 20, 512 << 20} // 32 MiB is the smallest max_cache the spec accepts here
	atlasLoads     = []float64{0.5, 0.9}
	atlasHold      = 30 * time.Second
	capacityWindow = time.Minute
	noiseWindow    = 2 * time.Minute
)

// parseCell reads a 0c cell named load/wait/bytes, e.g. 1.1/10ms/64K. Any load and setting will do, on the landscape's axes or not.
func parseCell(text string) (float64, point, error) {
	bad := fmt.Errorf("cell %q is not load/wait/bytes, e.g. 0.5/10ms/64K", text)
	parts := strings.Split(text, "/")
	if len(parts) != 3 {
		return 0, point{}, bad
	}
	load, err1 := strconv.ParseFloat(parts[0], 64)
	wait, err2 := time.ParseDuration(parts[1])
	size, inKiB := strings.CutSuffix(parts[2], "K")
	n, err3 := strconv.ParseInt(size, 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || !inKiB || !(load > 0) || math.IsInf(load, 0) || wait <= 0 || n <= 0 {
		return 0, point{}, bad
	}
	return load, point{wait, n << 10}, nil
}

// point is one flush setting, the unit the atlas moves between.
type point struct {
	Wait  time.Duration
	Bytes int64
}

// key renders a point compactly, e.g. 2ms/64K.
func (p point) key() string { return fmt.Sprintf("%s/%s", p.Wait, kib(p.Bytes)) }

// transition is one atlas move; age moves change max_segment_age at arm S's flush setting instead.
type transition struct {
	Axis       string
	From, To   point
	AgeFrom    time.Duration
	AgeTo      time.Duration
	isAgeShift bool
}

// atlasTransitions are the 0d moves: neighbouring and distant steps on each axis, diagonals, and segment-age changes.
func atlasTransitions() []transition {
	ms := func(f float64) time.Duration { return time.Duration(f * float64(time.Millisecond)) }
	k := func(n int64) int64 { return n << 10 }
	pair := func(axis string, a, b point) []transition {
		return []transition{{Axis: axis, From: a, To: b}, {Axis: axis, From: b, To: a}}
	}
	var out []transition
	out = append(out, pair("wait-near", point{ms(2), k(4096)}, point{ms(5), k(4096)})...)
	out = append(out, pair("wait-far", point{ms(0.5), k(4096)}, point{ms(20), k(4096)})...)
	out = append(out, pair("bytes-near", point{ms(10), k(64)}, point{ms(10), k(256)})...)
	out = append(out, pair("bytes-far", point{ms(10), k(16)}, point{ms(10), k(4096)})...)
	out = append(out, pair("diag-up", point{ms(1), k(16)}, point{ms(20), k(4096)})...)
	out = append(out, pair("diag-cross", point{ms(20), k(16)}, point{ms(1), k(4096)})...)
	s := point{static.Wait, static.Bytes}
	out = append(out,
		transition{Axis: "segment-age", From: s, To: s, AgeFrom: time.Hour, AgeTo: 10 * time.Second, isAgeShift: true},
		transition{Axis: "segment-age", From: s, To: s, AgeFrom: 10 * time.Second, AgeTo: time.Hour, isAgeShift: true},
	)
	return out
}

// buildPlan lists every run of the requested stages and shuffles them into one interleaved order (EXPERIMENT.md §9).
func buildPlan(o planOptions) (manifest, error) {
	m := manifest{Created: time.Now().UTC(), Seed: o.Seed, Capacity: o.Capacity, Stages: o.Stages}
	base := run{Mode: "produce", Workers: o.Workers, Batch: o.Batch, MsgSize: o.MsgSize, Wait: duration(static.Wait), Bytes: static.Bytes}
	if slices.Contains(o.Stages, "grid") {
		if len(o.Stages) > 1 {
			return m, fmt.Errorf("stage grid runs in blocks and cannot share a campaign with other stages")
		}
		if o.Capacity <= 0 {
			return m, fmt.Errorf("stage grid needs the capacity from 0a (--capacity or --capacity-from)")
		}
		var err error
		m.Disturbed = o.Grid.Disturbed
		m.Runs, err = buildGrid(base, o)
		return m, err
	}
	for _, stage := range o.Stages {
		if stage != "0a" && o.Capacity <= 0 {
			return m, fmt.Errorf("stage %s needs the capacity from 0a (--capacity or --capacity-from)", stage)
		}
		switch stage {
		case "0a":
			for rep := 1; rep <= o.CapacityReps; rep++ {
				r := base
				r.Stage, r.Arm, r.Duration, r.Rep = "0a", "S", duration(capacityWindow), rep
				r.ID = fmt.Sprintf("0a-closed-r%02d", rep)
				m.Runs = append(m.Runs, r)
			}
		case "0b":
			for rep := 1; rep <= o.NoiseReps; rep++ {
				m.Runs = append(m.Runs, noiseRun(base, o.Capacity, "S", "", rep))
			}
			for rep := 1; rep <= o.NullReps; rep++ {
				m.Runs = append(m.Runs, noiseRun(base, o.Capacity, "N", "null", rep))
			}
		case "0c":
			waits, loads := landscapeWaits, landscapeLoads
			if o.Coarse {
				waits, loads = coarseWaits, coarseLoads
			}
			for _, text := range o.Cells {
				load, p, err := parseCell(text)
				if err != nil {
					return m, err
				}
				for rep := 1; rep <= o.LandscapeReps; rep++ {
					m.Runs = append(m.Runs, cellRun(base, o, load, p.Wait, p.Bytes, rep))
				}
			}
			if len(o.Cells) > 0 {
				break
			}
			for _, load := range loads {
				for _, w := range waits {
					for _, b := range landscapeBytes {
						for rep := 1; rep <= o.LandscapeReps; rep++ {
							m.Runs = append(m.Runs, cellRun(base, o, load, w, b, rep))
						}
					}
				}
			}
		case "map":
			if o.Grid.Disturbed <= baseLoad {
				return m, fmt.Errorf("stage map needs the grid's disturbed load (--disturbed-from or --disturbed-load)")
			}
			m.Disturbed = o.Grid.Disturbed
			for load, waits := range map[float64][]time.Duration{baseLoad: quietMapWaits, o.Grid.Disturbed: mapWaits} {
				for _, w := range waits {
					for _, b := range landscapeBytes {
						for rep := 1; rep <= o.LandscapeReps; rep++ {
							m.Runs = append(m.Runs, cellRun(base, o, load, w, b, rep))
						}
					}
				}
			}
			slices.SortFunc(m.Runs, func(a, b run) int { return strings.Compare(a.ID, b.ID) })
		case "cache":
			for _, size := range cacheSizes {
				for rep := 1; rep <= o.CacheReps; rep++ {
					r := base
					r.Stage, r.Mode, r.Load, r.Rate, r.Duration, r.Rep = "cache", "mix", 0.5, rateFor(0.5, o.Capacity), duration(o.LandscapeWin), rep
					r.Warmup = duration(o.Warmup)
					r.Cache = size
					r.ID = fmt.Sprintf("cache-l050-c%s-r%02d", kib(size), rep)
					m.Runs = append(m.Runs, r)
				}
			}
		case "load":
			m.Runs = append(m.Runs, loadRuns(base, o)...)
		case "0d":
			for _, load := range atlasLoads {
				for _, tr := range atlasTransitions() {
					if len(o.AtlasAxes) > 0 && !slices.Contains(o.AtlasAxes, tr.Axis) {
						continue
					}
					for rep := 1; rep <= o.AtlasReps; rep++ {
						m.Runs = append(m.Runs, atlasRun(base, tr, load, o.Capacity, rep))
					}
				}
			}
		default:
			return m, fmt.Errorf("unknown stage %q (have: 0a, 0b, 0c, cache, 0d, load, map, grid)", stage)
		}
	}
	rng := rand.New(rand.NewPCG(o.Seed, o.Seed^0x9e3779b97f4a7c15))
	rng.Shuffle(len(m.Runs), func(i, j int) { m.Runs[i], m.Runs[j] = m.Runs[j], m.Runs[i] })
	return m, nil
}

// cellRun holds one setting at one load, for 0c and the map.
func cellRun(base run, o planOptions, load float64, w time.Duration, b int64, rep int) run {
	r := base
	r.Stage, r.Load, r.Rate, r.Duration, r.Rep = "0c", load, rateFor(load, o.Capacity), duration(o.LandscapeWin), rep
	r.Warmup = duration(o.Warmup)
	r.Wait, r.Bytes = duration(w), b
	r.ID = fmt.Sprintf("0c-l%03d-w%s-b%s-r%02d", pct(load), slug(w.String()), kib(b), rep)
	return r
}

// noiseRun is one 0b repetition of static at half capacity, with or without a tuner observing.
func noiseRun(base run, capacity float64, arm, tuner string, rep int) run {
	r := base
	r.Stage, r.Arm, r.Tuner, r.Rep = "0b", arm, tuner, rep
	r.Load, r.Rate, r.Duration = 0.5, rateFor(0.5, capacity), duration(noiseWindow)
	r.ID = fmt.Sprintf("0b-%s-r%02d", arm, rep)
	return r
}

// atlasRun holds a for atlasHold, switches to b through the schedule, and holds b for atlasHold.
func atlasRun(base run, tr transition, load, capacity float64, rep int) run {
	r := base
	r.Stage, r.Load, r.Rate, r.Rep = "0d", load, rateFor(load, capacity), rep
	r.Duration, r.SwitchAt = duration(2*atlasHold), duration(atlasHold)
	r.Wait, r.Bytes = duration(tr.From.Wait), tr.From.Bytes
	at := atlasHold.String()
	if tr.isAgeShift {
		r.RollAge = duration(tr.AgeFrom)
		r.Schedule = fmt.Sprintf("%s:max_segment_age=%s", at, tr.AgeTo)
		r.From, r.To = "age="+tr.AgeFrom.String(), "age="+tr.AgeTo.String()
	} else {
		var steps []string
		if tr.From.Wait != tr.To.Wait {
			steps = append(steps, fmt.Sprintf("%s:max_flush_wait=%s", at, tr.To.Wait))
		}
		if tr.From.Bytes != tr.To.Bytes {
			steps = append(steps, fmt.Sprintf("%s:max_flush_bytes=%d", at, tr.To.Bytes))
		}
		r.Schedule = strings.Join(steps, ",")
		r.From, r.To = tr.From.key(), tr.To.key()
	}
	r.Arm = tr.Axis
	r.ID = fmt.Sprintf("0d-l%03d-%s-%s-to-%s-r%02d", pct(load), tr.Axis, slug(r.From), slug(r.To), rep)
	return r
}

// rateFor turns a load fraction into an offered rate, whole messages per second.
func rateFor(load, capacity float64) int64 { return int64(math.Round(load * capacity)) }

// pct renders a load fraction as whole percent.
func pct(load float64) int { return int(math.Round(load * 100)) }

// kib renders a byte count in KiB, e.g. 64K.
func kib(n int64) string { return fmt.Sprintf("%dK", n>>10) }

// slug makes a transition endpoint safe for a directory name.
func slug(s string) string { return strings.NewReplacer("/", "_", "=", "", "µ", "u").Replace(s) }

// writeManifest writes m into dir/manifest.json, refusing to overwrite a campaign that already has one.
func writeManifest(dir string, m manifest) error {
	path := filepath.Join(dir, "manifest.json")
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%s already exists; pick a new campaign directory", path)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// readManifest loads dir/manifest.json.
func readManifest(dir string) (manifest, error) {
	var m manifest
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return m, err
	}
	return m, json.Unmarshal(b, &m)
}
