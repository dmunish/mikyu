# Status

Where the experiment in [EXPERIMENT.md](../EXPERIMENT.md) stands, as of 2026-12-22. Update this file as work lands; the plan itself holds only the design.

| Part | State |
|---|---|
| Phase 0: capacity, noise floor, coarse landscape, step-response atlas | Done. Decision: **go** |
| Phase 0: `max_cache` row | 6 of 9 runs done, not analysed; the smallest size needs a rerun |
| Null tuner (arm N) | Works on the client signal and rolling-median baseline; checked in one short laptop run |
| Tuner GA (PSO) and the trigger | Built; the trigger replayed on Phase 0, GA checked in one short laptop run |
| Driver for the grid: arms S, N, GA, F, R; conditions steady, step, ramp | Built; checked in one tiny laptop pilot |
| Load check that picks the pilot's disturbed load | Built; checked on made-up runs and a laptop |
| Pilot analysis (`analysis/pilot.py`) | Built; checked on made-up runs (`test_pilot.py`) and a laptop pilot |
| Tuners GT, LA, LT; arm O; the noise condition; the composite series E and the grid's figures | Not started |
| Pilot, main grid, figures, email to the authors | Not started |

## Next steps

1. **Pilot on the VM** (§10; command in [VM.md](VM.md)): recalibrate, pick the disturbed load, then S, GA, F and R on the load step, 2 repetitions. `analysis/pilot.py` judges the two gates of §10; stop and rethink if either fails, or if the load check finds no fitting load.
2. **Build GT, LA and LT** (§7.1–7.3), arm O and the noise condition. They implement the `policy` interface in `tuner/policy.go` and use `trigger.go`; returning `stateAdapt` freezes the baseline.
3. **Minimum grid** (§10, about 4 h), then the figures and the email.

## Findings so far

All with sync durability, 1 KiB messages, 32 workers and batches of 8, on the VM in [VM.md](VM.md). Each landscape cell is a single run. [`results/summary.csv`](results/summary.csv) has every run.

**Capacity.** C = 76.8k msg/s (three runs: 76.7k, 77.9k, 76.8k).

**Load check for the pilot** (22 December, `results/pilot-cal-runs.tar.gz`). C = 78.6k msg/s, objective 13.1 ms. Two 60 s runs per cell, first 5 s dropped:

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
- **The trigger thresholds were chosen and scored on the same data** (§7.3). The pilot is their first real test.
- **The load step may be too weak on a fast host**: there the default at 0.9·C missed the objective by only 0.1 ms.
- **The `max_cache` runs at 16 MiB failed**, because the spec requires at least 32 MiB. The driver now plans 32 MiB.

## Side result: adaptive linger

A prototype (branch `linger`) replaced the fixed `max_flush_wait / 8` sleep with a wait that ends as soon as writers stop arriving. Against the fixed linger (24 cells each, one run per cell), it removed the cliff and held p99 at 1.7 to 2.4 ms, but did about 4 times the commits of 10 ms / 256 KiB at 0.5·C and used about 70 % more broker CPU. In effect it never waits, so the knobs stop trading latency for cost. One run also had an unexplained stall (p99 1.46 s).

It is not part of this experiment and its code is not on this branch. The untested follow-up is to keep `max_flush_wait` as the limit, and stop waiting once every append in flight is already staged.
