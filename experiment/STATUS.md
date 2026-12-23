# Status

Where the experiment in [EXPERIMENT.md](../EXPERIMENT.md) stands, as of 2026-12-23. Update this file as work lands; the plan itself holds only the design.

| Part | State |
|---|---|
| Phase 0: capacity, noise floor, coarse landscape, step-response atlas | Done. Decision: **go** |
| Phase 0: `max_cache` row | 6 of 9 runs done, not analysed; the smallest size needs a rerun |
| Null tuner (arm N) | Works on the client signal and rolling-median baseline; checked in one short laptop run |
| Tuner GA (PSO) and the trigger | Built; the trigger replayed on Phase 0, GA checked in one short laptop run |
| Driver for the grid: arms S, N, GA, GT, LA, LT, F, R; conditions steady, step, ramp | Built; ran the pilot |
| Load check that picks the pilot's disturbed load | Built; picked 0.9·C for the pilot |
| Pilot analysis (`analysis/pilot.py`) | Built; checked on made-up runs (`test_pilot.py`) |
| Pilot (S, GA, F, R on the step, 2 repetitions) | Done. Both gates passed: **go** |
| Tuners GT, LA, LT | Built; checked on a made-up queue and in one short laptop run each |
| Grid analysis and figures (`analysis/grid.py`, `analysis/figures.py`), with the composite series E | Built; checked on made-up campaigns with known answers (`test_grid.py`) and run on the pilot |
| Settings map that E needs (driver stage `map`) | Built; not run yet |
| Arm O; the noise condition | Not started; needed only for the full grid |
| Main grid, email to the authors | Not started |

## Next steps

1. **Grid on the VM** (§10, command in [VM.md](VM.md)): the settings map, then all 8 built arms on steady and step, 5 repetitions, 80 runs. With recalibration about 7 h and $2.
2. **Figures, the one-page write-up and the email.**
3. Optional: arm O and the noise condition, then the full grid.

## Findings so far

All with sync durability, 1 KiB messages, 32 workers and batches of 8, on the VM in [VM.md](VM.md). Each landscape cell is a single run. [`results/summary.csv`](results/summary.csv) has every run.

**Capacity.** C = 76.8k msg/s (three runs: 76.7k, 77.9k, 76.8k).

**The pilot: moving the setting causes GA's jitter, not where it ends up.** 23 December, `results/pilot2-runs.tar.gz`: C = 91.6k msg/s, objective 5.1 ms, commit target 562/s, step to 0.9·C. One figure per repetition, over the 120 disturbed seconds:

| Arm | Median second's p99 | IQR of per-second p99 | Worst second | Seconds over the objective | Commits/s |
|---|---|---|---|---|---|
| S | 5.9, 5.5 ms | 1.02, 0.77 ms | 26, 24 ms | 114, 102 | 478, 500 |
| F | 4.6, 4.5 ms | 0.48, 0.43 ms | 50, 22 ms | 23, 15 | 570, 556 |
| R | 5.0, 5.3 ms | 241, 740 ms | 2393, 2366 ms | 56, 69 | 778, 576 |
| GA | 5.1, 5.6 ms | 232, 839 ms | 2408, 2393 ms | 60, 61 | 770, 568 |

- GA finds good settings: held still (F), they beat the default on latency and jitter.
- Replaying GA's moves with no tuner (R) gives the same spikes, so the moves cause them and the tuner process does not. By IQR, F − S is −0.5 and −0.3 ms, R − F +241 and +740 ms, GA − R −9 and +98 ms.
- The spikes come from trying waits of about 16 ms or more, which fall off the cliff below; the backlog then spoils the settings tried next, even good ones. GA delivered under 95 % of the load in 18 and 19 % of the disturbed seconds.
- At 0.25·C, where nothing needs tuning, GA's IQR is 1.4 to 2.3 ms against S's 0.2 to 0.5.
- Two repetitions are a hint, not a result, and the size of the spikes depends on the 256-message cap (below). Exploration and switching are not separated: the pilot's session has no settings map, and one from another host does not fit (it puts S's mean excess at 8.5 ms where S measured 1.2).

**An earlier load check** (22 December, `results/pilot-cal-runs.tar.gz`). C = 78.6k msg/s, objective 13.1 ms. Two 60 s runs per cell, first 5 s dropped:

| Load | Setting | p99 against the objective | Seconds over it | IQR of per-second p99 |
|---|---|---|---|---|
| 0.9·C | default | +44 % (one 160 ms stall), +11 % | 73 %, 73 % | 2.6, 2.5 ms |
| 0.9·C | 10 ms / 64 KiB | −15 %, −10 % | 11 %, 13 % | 1.4, 1.7 ms |
| 0.95·C | default | +19 %, +35 % | 76 %, 89 % | 3.0, 7.3 ms |
| 0.95·C | 10 ms / 64 KiB | −4 %, −9 % | 18 %, 9 % | 1.0, 1.6 ms |

The change at 0.9·C seen in Phase 0's single runs holds: the default misses the objective and 10 ms / 64 KiB meets it.

**Noise at 0.5·C.** Run p99 is 11.1 ms with a standard deviation of 0.7 ms. The null tuner adds 0.55 ms, which is not significant (p = 0.13, 5 runs against 10).

**The best setting depends on load.** This is the go decision. Cheapest setting that meets the objective of 11.9 ms:

| Load | `max_flush_wait` / `max_flush_bytes` | p99 | Commits/s |
|---|---|---|---|
| 0.25·C | 10 ms / 256 KiB | 9.6 ms | 474 |
| 0.5·C | 10 ms / 4 MiB | 11.3 ms | 473 |
| 0.9·C | 10 ms / 64 KiB | 10.8 ms | 698 |

The first two are near-ties with their neighbours, so the real change is between 0.5·C and 0.9·C, where the default (10 ms / 4 MiB) misses the objective (median 13.4 ms over 7 runs). Away from the cliff, p99 is nearly flat while commits/s vary about tenfold.

**A cliff at long waits.** At 50 ms and 0.5·C or more, and at 20 ms / 4 MiB under 0.9·C, p99 reaches seconds and as little as 44 % of the load is delivered. The flusher sleeps `max_flush_wait / 8` before each commit, and at most 32 × 8 = 256 messages can be waiting, so throughput is capped near 256 messages per cycle. The cliff should therefore move with the number of producers; that has not been tested.

**The broker cannot see the cliff.** Calls still take about 15 ms at p99 there, because the queueing is in the client. This is why the tuner reads client-side latency.

**Switching is nearly free.** `UpdateQueue` takes 1 to 2.5 ms, and for most moves the extra p99 in the next 10 s is within noise. The exceptions are at 0.9·C: leaving the cliff takes 8 to 9 s to drain the backlog, and moves between 1 ms / 4 MiB and 20 ms / 16 KiB peak at 27 to 36 ms.

**The p99 floor is the disk.** It comes from the tail of `fdatasync`, met twice: a call waits for the commit in flight, then for its own. It differs between physical hosts: the same cells gave 8 to 11 ms in one VM session and 2 to 5 ms in another. Never compare absolute latencies across sessions.

## Known gaps

- **The `tuner.csv` files of the finished campaigns predate the client signal.** Their `p99_ns` and `signal_p99_ns` are broker latency; new files put that in `broker_p99_ns`.
- **The trigger thresholds were chosen and scored on the same data** (§7.3). GT and LT in the grid are their first real test.
- **The load step may be too weak on a fast host**: there the default at 0.9·C missed the objective by only 0.1 ms.
- **The `max_cache` runs at 16 MiB failed**, because the spec requires at least 32 MiB. The driver now plans 32 MiB.

## Side result: adaptive linger

A prototype (branch `linger`) replaced the fixed `max_flush_wait / 8` sleep with a wait that ends as soon as writers stop arriving. Against the fixed linger (24 cells each, one run per cell), it removed the cliff and held p99 at 1.7 to 2.4 ms, but did about 4 times the commits of 10 ms / 256 KiB at 0.5·C and used about 70 % more broker CPU. In effect it never waits, so the knobs stop trading latency for cost. One run also had an unexplained stall (p99 1.46 s).

It is not part of this experiment and its code is not on this branch. The untested follow-up is to keep `max_flush_wait` as the limit, and stop waiting once every append in flight is already staged.
