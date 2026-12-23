// Command phase0 plans and runs the calibration campaign of EXPERIMENT.md §5: capacity (0a), noise floor (0b), landscape (0c and the cache row), the step-response atlas (0d), the load check that picks the grid's disturbed load, the settings map that prices GA's exploration, and the tuner grid of §6 and §8, whose F and R runs are built from GA's when they start. Analysis reads the run outputs separately.
//
//	phase0 plan --campaign experiment/runs/0a --stages 0a
//	phase0 run  --campaign experiment/runs/0a
//	phase0 plan --campaign experiment/runs/p0 --stages 0b,0c,cache,0d --capacity-from experiment/runs/0a
//	phase0 plan --campaign experiment/runs/cal --stages 0b,load --capacity-from experiment/runs/0a
//	phase0 plan --campaign experiment/runs/pilot --stages grid --capacity-from experiment/runs/0a --targets-from experiment/runs/cal --disturbed-from experiment/runs/cal
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

func main() {
	if err := dispatch(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "phase0:", err)
		os.Exit(1)
	}
}

// dispatch routes the subcommand.
func dispatch(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: phase0 plan|run [flags]")
	}
	switch args[0] {
	case "plan":
		return planCmd(args[1:])
	case "run":
		return runCmd(args[1:])
	default:
		return fmt.Errorf("unknown subcommand %q (have: plan, run)", args[0])
	}
}

// planCmd writes a campaign manifest.
func planCmd(args []string) error {
	fs := flag.NewFlagSet("plan", flag.ContinueOnError)
	campaign := fs.String("campaign", "", "campaign directory to create")
	stages := fs.String("stages", "0a", "comma-separated stages: 0a, 0b, 0c, cache, 0d, load, map (each setting held at the grid's two loads, for the composite series E); or grid alone")
	capacity := fs.Float64("capacity", 0, "capacity C in messages/s; loads are fractions of it")
	capacityFrom := fs.String("capacity-from", "", "take C as the median throughput of a finished 0a campaign")
	o := planOptions{}
	fs.Uint64Var(&o.Seed, "seed", uint64(time.Now().UnixNano()), "seed of the interleaved run order")
	fs.IntVar(&o.Workers, "workers", 32, "producer workers")
	fs.IntVar(&o.Batch, "batch", 8, "messages per append call; 32 workers × 8 KiB lets a group reach the 64–256 KiB thresholds")
	fs.IntVar(&o.MsgSize, "msg-size", 1024, "message size in bytes")
	fs.IntVar(&o.CapacityReps, "capacity-reps", 3, "0a repetitions")
	fs.IntVar(&o.NoiseReps, "noise-reps", 10, "0b repetitions of static")
	fs.IntVar(&o.NullReps, "null-reps", 5, "0b repetitions with the null tuner observing (the signal's noise, and a first N − S)")
	fs.IntVar(&o.LandscapeReps, "landscape-reps", 1, "0c repetitions per setting")
	fs.IntVar(&o.CacheReps, "cache-reps", 3, "repetitions per max_cache size")
	fs.IntVar(&o.AtlasReps, "atlas-reps", 3, "0d repetitions per transition and load")
	fs.DurationVar(&o.LandscapeWin, "landscape-window", 20*time.Second, "0c and cache run length: 20s screens, 30s confirms (EXPERIMENT.md §5)")
	fs.IntVar(&o.LoadReps, "load-reps", 2, "load check: repetitions per load and setting")
	fs.DurationVar(&o.LoadWin, "load-window", time.Minute, "load check: run length")
	fs.DurationVar(&o.Warmup, "warmup", 5*time.Second, "seconds analysis discards at the start of each 0c, cache and load run; recorded in the manifest")
	cells := fs.String("cells", "", "0c: hold exactly these load/wait/bytes cells, comma-separated, e.g. 0.5/10ms/64K,1.1/10ms/256K")
	axes := fs.String("atlas-axes", "", "0d: only these transition axes, comma-separated (wait-far, bytes-far, diag-up, diag-cross, segment-age, wait-near, bytes-near); empty is all")
	fs.BoolVar(&o.Coarse, "coarse", false, "0c coarse pass: 4 waits × 4 byte sizes × 3 loads")
	arms := fs.String("arms", "S,GA,F,R", "grid: comma-separated arms (S, W, N, GA, GC, RS, SB, GT, LA, LT, F, R)")
	conditions := fs.String("conditions", "step", "grid: comma-separated conditions (steady, step, ramp)")
	timeline := fs.String("timeline", "60s,120s,60s", "grid: baseline, disturbed and recovery lengths")
	fs.IntVar(&o.Grid.Reps, "grid-reps", 2, "grid: repetition blocks")
	fs.Float64Var(&o.Grid.Disturbed, "disturbed-load", 0.9, "grid: load during the step, and at the top of the ramp, as a fraction of capacity")
	disturbedFrom := fs.String("disturbed-from", "", "grid: take the disturbed load from this campaign's finished load check, instead of --disturbed-load; no fitting load is an error")
	targetsFrom := fs.String("targets-from", "", "grid: take the tuners' objective and commit target from this campaign's finished 0b runs of S")
	objective := fs.Duration("objective", 0, "grid: the tuners' latency objective, instead of --targets-from")
	commitTarget := fs.Float64("commit-target", 0, "grid: the tuners' commits per second target, instead of --targets-from")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *campaign == "" {
		return errors.New("--campaign is required")
	}
	o.Grid.Arms, o.Grid.Conditions = splitList(*arms), splitList(*conditions)
	o.Grid.Targets = targets{Objective: duration(*objective), Commits: *commitTarget}
	if *targetsFrom != "" {
		t, err := readTargets(*targetsFrom)
		if err != nil {
			return err
		}
		o.Grid.Targets = t
	}
	if *disturbedFrom != "" {
		set := false
		fs.Visit(func(f *flag.Flag) { set = set || f.Name == "disturbed-load" })
		if set {
			return errors.New("--disturbed-from and --disturbed-load exclude each other")
		}
		if o.Grid.Targets.Objective <= 0 {
			return errors.New("--disturbed-from judges loads by the objective; add --targets-from or --objective")
		}
		load, report, err := pickLoad(*disturbedFrom, time.Duration(o.Grid.Targets.Objective))
		fmt.Print(report)
		if err != nil {
			return err
		}
		fmt.Printf("disturbed load: %g·C\n", load)
		o.Grid.Disturbed = load
	}
	spans := splitList(*timeline)
	if len(spans) != len(o.Grid.Timeline) {
		return errors.New("--timeline takes three lengths: baseline, disturbed, recovery")
	}
	for i, s := range spans {
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 {
			return fmt.Errorf("--timeline: %q is not a positive length", s)
		}
		o.Grid.Timeline[i] = d
	}
	o.Stages = splitList(*stages)
	o.Cells, o.AtlasAxes = splitList(*cells), splitList(*axes)
	o.Capacity = *capacity
	if *capacityFrom != "" {
		c, err := readCapacity(*capacityFrom)
		if err != nil {
			return err
		}
		o.Capacity = c
	}
	m, err := buildPlan(o)
	if err != nil {
		return err
	}
	if err := writeManifest(*campaign, m); err != nil {
		return err
	}
	var total time.Duration
	for _, r := range m.Runs {
		total += time.Duration(r.Duration) + 10*time.Second
	}
	fmt.Printf("%d runs, about %s of bench time, written to %s\n", len(m.Runs), total.Round(time.Minute), filepath.Join(*campaign, "manifest.json"))
	return nil
}

// runCmd executes a campaign, resuming past runs that already completed.
func runCmd(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	o := execOptions{}
	fs.StringVar(&o.Campaign, "campaign", "", "campaign directory holding manifest.json")
	fs.StringVar(&o.Mikyu, "mikyu", filepath.Join("experiment", "bin", exe("mikyu")), "mikyu binary (go build -o experiment/bin/ ./cmd/mikyu)")
	fs.StringVar(&o.Tuner, "tuner", filepath.Join("experiment", "bin", exe("tuner")), "tuner binary (go build -o experiment/bin/ ./experiment/tuner)")
	fs.StringVar(&o.DataRoot, "data-root", filepath.Join("experiment", "data"), "where each run's fresh data directory is made; keep it on the disk under test")
	fs.BoolVar(&o.KeepData, "keep-data", false, "keep each run's data directory")
	fs.BoolVar(&o.DryRun, "dry-run", false, "print the commands without running anything")
	fs.StringVar(&o.Only, "only", "", "run only IDs with this prefix, e.g. 0d-l090")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if o.Campaign == "" {
		return errors.New("--campaign is required")
	}
	if !o.DryRun {
		for _, bin := range []string{o.Mikyu, o.Tuner} {
			if _, err := os.Stat(bin); err != nil {
				return fmt.Errorf("%s: %w (build it first)", bin, err)
			}
		}
	}
	root, err := filepath.Abs(o.DataRoot)
	if err != nil {
		return err
	}
	o.DataRoot = root
	o.Log = func(format string, a ...any) { fmt.Printf(format+"\n", a...) }
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	return executeCampaign(ctx, o)
}

// splitList splits a comma-separated flag value.
func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// exe adds the platform's executable suffix.
func exe(name string) string {
	if runtime.GOOS == "windows" {
		return name + ".exe"
	}
	return name
}
