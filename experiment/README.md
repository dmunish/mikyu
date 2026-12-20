# experiment

Code for [EXPERIMENT.md](../EXPERIMENT.md). Two programs:

- **`tuner/`**: the online tuner of §7. It dials a running daemon, reads `append_duration` every control interval, decides, and applies `max_flush_wait` and `max_flush_bytes` through `UpdateQueue`. It writes `tuner.csv` (§7.4). Today it has one policy, `null` (arm N: it observes and never changes anything). The search tuners GA, GT, LA and LT plug into the same `policy` interface.
- **`phase0/`**: plans and runs the calibration campaign of §5. Analysis is done separately, in Python, from the files each run leaves.

## Build

```powershell
go build -o experiment/bin/ ./cmd/mikyu ./experiment/tuner ./experiment/phase0
```

## Phase 0

Capacity first, because every later load is a fraction of it:

```powershell
experiment/bin/phase0 plan --campaign experiment/runs/0a --stages 0a
experiment/bin/phase0 run --campaign experiment/runs/0a
```

Then the rest, interleaved in one shuffled order. `--capacity-from` takes C as the median throughput of the finished 0a runs; `--coarse` plans the 4 × 4 × 3 landscape pass instead of the full one:

```powershell
experiment/bin/phase0 plan --campaign experiment/runs/p0 --stages 0b,0c,cache,0d --capacity-from experiment/runs/0a
experiment/bin/phase0 run --campaign experiment/runs/p0
```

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
