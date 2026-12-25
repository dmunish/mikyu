# experiment

Everything needed to run the experiment in [EXPERIMENT.md](../EXPERIMENT.md). New here? Read [REPORT.md](REPORT.md): what was done, why, how, and what it showed. [STATUS.md](STATUS.md) says what comes next.

- **[STATUS.md](STATUS.md)**: progress, findings, next steps, known gaps.
- **[VM.md](VM.md)**, **`vm/`**: the benchmark machine and the scripts that create it and run campaigns on it.
- **`results/`**: every finished run, compressed, and `summary.csv` with one row per run.
- **`figures/`**: the main figures of each finished grid.
- **`analysis/`**: Python scripts behind the numbers in the plan and STATUS.md.

- **`tuner/`**: the online tuner of §7. It dials a running daemon, follows the bench's `series.csv` (`--series`) for corrected client latency and delivered share, decides every control interval, and applies `max_flush_wait` and `max_flush_bytes` through `UpdateQueue`. It writes `tuner.csv` (§7.4). Its policies are `null` (arm N: it observes and never changes anything), `ga` and `gt` (PSO, always on or triggered; both need `--objective` and `--commit-target`), `la` and `lt` (small local steps, always on or triggered; both need `--objective`), and the rivals of §6: `gc` (PSO in single steps), `rs` (random search on PSO's budget) and `sb` (safe Bayesian optimization, needs `--objective`). `go test ./experiment/tuner -run Simulated -v` runs them on a made-up queue.
- **`phase0/`**: plans and runs the calibration campaign of §5 and the tuner grid of §6 and §8. Analysis is done separately, in Python, from the files each run leaves.

## Build

```powershell
go build -o experiment/bin/ ./cmd/mikyu ./experiment/tuner ./experiment/phase0
```

## Phase 0

The finished campaigns are in `results/`; plan new ones under new names, because `plan` refuses to overwrite a manifest. These commands run on any machine, but only VM runs count (§9).

Capacity comes first, because every later load is a fraction of it:

```powershell
experiment/bin/phase0 plan --campaign experiment/runs/cal-0a --stages 0a
experiment/bin/phase0 run --campaign experiment/runs/cal-0a
```

Then screen the landscape at 20 s per cell. `--capacity-from` takes C as the median throughput of the finished 0a runs; `--coarse` plans 4 waits × 4 byte limits × 3 loads instead of the full grid:

```powershell
experiment/bin/phase0 plan --campaign experiment/runs/cal-screen --stages 0c --coarse --capacity-from experiment/runs/cal-0a
experiment/bin/phase0 run --campaign experiment/runs/cal-screen
```

Then confirm the cells that matter, each named `load/wait/bytes`:

```powershell
experiment/bin/phase0 plan --campaign experiment/runs/cal-confirm --stages 0c --cells 0.5/10ms/64K,0.9/10ms/64K --landscape-window 30s --landscape-reps 3 --capacity-from experiment/runs/cal-0a
experiment/bin/phase0 run --campaign experiment/runs/cal-confirm
```

The tuner grid takes its capacity, the tuners' targets and the disturbed load from campaigns of the same VM session. Here `cal` was planned with `--stages 0b,load`; its load check (§10) makes `plan` fail when no load fits. `--disturbed-load` sets the load by hand instead.

```powershell
experiment/bin/phase0 plan --campaign experiment/runs/pilot --stages grid --arms S,GA,F,R --conditions step --grid-reps 2 --capacity-from experiment/runs/cal-0a --targets-from experiment/runs/cal --disturbed-from experiment/runs/cal
experiment/bin/phase0 run --campaign experiment/runs/pilot
```

The analysis also needs each setting held still at the grid's two loads, in the same session, to price what the global search tries (§6). `map` takes the same options for capacity, targets and load as the grid:

```powershell
experiment/bin/phase0 plan --campaign experiment/runs/map --stages map --capacity-from experiment/runs/cal-0a --targets-from experiment/runs/cal --disturbed-from experiment/runs/cal
experiment/bin/phase0 run --campaign experiment/runs/map
```

F and R are built from the GA run of the same block when they start: F holds the best setting GA knew when the disturbance ended, and R replays GA's moves through `--schedule`. The manifest names that run as `source`; what F and R really ran is in their `driver.json`. `--timeline` shortens the 60 s, 120 s, 60 s phases for a dry run on a laptop.

- `--atlas-axes` picks the 0d transitions, and `--warmup` records how many seconds the analysis should discard.
- `run --dry-run` prints every command without starting anything.
- `run` resumes: it skips runs that already have a complete result, so an interrupted campaign is rerun with the same command.
- `--only <prefix>` limits a run to some IDs.

## What a run does

Each run gets:
- a fresh data directory under `experiment/data/`, removed afterwards unless `--keep-data`;
- its own daemon on a free loopback port, with latency histograms on;
- the tuner, when the run has one;
- `mikyu bench run --access remote` against that daemon.

The daemon is started by the driver rather than by the bench's daemon access because the bench picks a random port that the tuner could not learn.

Per-run outputs are in `experiment/runs/<campaign>/<id>/`:
- `bench/<bench run ID>/`: `result.json` and `series.csv`;
- `tuner.csv`;
- `driver.json`: target, free disk space before the run, the exact commands, and any errors;
- logs from each process.

Raw run directories are ignored by git; each campaign's `manifest.json` is committed.

## Analysis

Unpack the finished runs into `runs/`, and set up Python once:

```powershell
tar -xzf experiment/results/phase0-runs.tar.gz -C experiment/runs
tar -xzf experiment/results/pilot-cal-runs.tar.gz -C experiment/runs
tar -xzf experiment/results/pilot2-runs.tar.gz -C experiment/runs
tar -xzf experiment/results/grid1-runs.tar.gz -C experiment/runs
tar -xzf experiment/results/shift-runs.tar.gz -C experiment/runs
cd experiment/analysis
uv venv
uv pip install -r requirements.txt
```

Run a script with `uv run --no-project <command>`, from `experiment/analysis`:

| Command | Shows |
|---|---|
| `python noise.py ../runs/phase0` | 0b: run-to-run noise and N − S |
| `python landscape.py ../runs/phase0` | 0c: the surface at each load, and the cheapest feasible setting |
| `python atlas.py ../runs/phase0` | 0d: the cost of each switch |
| `python commit.py ../runs/phase0` | commit latency beside client latency |
| `python trunc.py ../runs/phase0` | what shorter runs would have shown (§5) |
| `python cal.py ../runs/phase0` | how well per-second p99s estimate a run's p99 |
| `python trigger.py ../runs/phase0 ../runs/linger-fixed` | trigger and objective calibration (§7.3, §9) |
| `python review.py ../runs/phase0 ../runs/linger-fixed` | broker against client latency, and jitter metrics' power (§9) |
| `python linger_ab.py ../runs` | the adaptive linger comparison in STATUS.md |
| `python pilot.py ../runs/pilot2` | the pilot: run checks, jitter and latency per arm, the go/no-go gates, and a first decomposition (`python test_pilot.py` checks the script itself) |
| `python grid.py ../runs/<grid> --map ../runs/<map>` | the grid (§9): run checks, metrics per arm, the decomposition, the 2×2 of tuner designs, the rivals against LT, safety, cost and the trigger rules; `--csv` writes one row per run (`python test_grid.py` checks it) |
| `python figures.py ../runs/<grid> <output dir>` | the two main figures of §9, as PNG; `--all --map ../runs/<map> --atlas ../runs/phase0` draws the rest |
| `python shift.py ../runs/<cal> ../runs/<0c campaign>...` | the workload check (§10): does W still meet the objective on other loads and workloads, and if not, does another setting? |
| `python gp.py ../runs/phase0` | the fit behind SB's models (§7.5) |
| `python summary.py ../runs/<campaign>...` | the rows of `results/summary.csv` |

The first archive holds `phase0-0a` (capacity), `phase0` (0b, 0c, `max_cache`, 0d), `linger-fixed` and `linger-adaptive`; the second a load check without a grid; the third the pilot and its calibration (`pilot2-0a`, `pilot2-cal`, `pilot2`).
