# Experiment plan: where does online-tuning jitter come from, and what removes it?

Branch: `tune`. This file is the design. Progress, results and next steps: [`experiment/STATUS.md`](experiment/STATUS.md). Code: [`experiment/`](experiment/README.md). VM: [`experiment/VM.md`](experiment/VM.md).

---

## 0. In one paragraph

FrameMQ [1] tunes a video pipeline online with particle swarm optimization (PSO). Its own Table 2 shows the optimizer **raising jitter in both network conditions**:
- from 2.07 to 7.58 ms on a clean network;
- from 1.12 to 14.79 ms under netem.

On the clean network it also **raised mean latency**, from 259.74 to 358.64 ms. The paper does not say where that jitter comes from. There are four candidates:
1. the cost of watching the system;
2. the transient of each reconfiguration;
3. time spent at bad configurations while searching;
4. the configuration it finally settles on.

Its future-work section proposes threshold-based updates as the remedy, but does not test them. This experiment uses mikyu's live-mutable broker knobs and its replayable bench schedule to **separate those four costs**. It then runs a 2×2 comparison of tuner designs to find which design factor causes the jitter:
- **when** the tuner acts: always, or only when triggered;
- **how far** it moves: global search, or local steps within a trust region.

---

## 1. Design choices and their sources

| Choice | Reason | Source |
|---|---|---|
| Decompose the jitter (arms N, F, R and the atlas) before comparing tuners | FrameMQ's Table 2 confounds four costs in one number | [1] |
| A 2×2 of tuner factors: always/triggered × global/local | Each factor's effect is measured on its own | Safe exploration: OnlineTune [3], SafeOpt [9] |
| A step-response atlas in Phase 0 | Reconfiguration cost is rarely measured, and it checks the decomposition's switching term | Classic control step response [12] |
| The trigger threshold comes from a measured noise floor; FrameMQ's ≥ 40 % rule is the comparison | A per-interval p99 is noisy | TUNA [4]; FrameMQ §7.2 [1] |
| Loads are fractions of measured sync capacity | Capacity under `sync` depends heavily on the disk and worker count, so a fixed rate would mean a different load on each machine | — |
| One Azure Linux VM with data on its local SSD | A network-attached disk adds other tenants' noise and throughput caps or burst credits, which a tuner could end up adapting to | — |
| Randomized interleaved run order, bootstrap CIs, repetitions sized from noise | Otherwise drift lands on one arm | Mytkowicz et al. [10], Kalibera & Jones [11] |
| Rivals: a good fixed setting, step-capped PSO, random search, safe Bayesian optimization | They test whether any tuner beats a well-chosen setting, whether step size or the algorithm drives the jitter, and whether PSO's structure buys anything | Group Commit Self-Clocks [15]: a tuned flush delay gains little under load; Schmied et al. [6]: random search was within 4 % of BO/RL; SafeOpt [9] |
| Two coupled knobs, `max_flush_wait` × `max_flush_bytes` (§4.1) | In 1-D, PSO degenerates toward grid search and a local climb can hardly lose, so the global-vs-local factor would be decided by the setup | FrameMQ searched 4-D [1] |
| The tuner's three costs: its own process, its polling load on the broker (arm N), contention on a shared machine (§7.4) | Tuner overhead is usually unreported | FrameMQ §7.2 lists the abstraction's own cost as unmeasured [1] |

Out of scope, with the reason:
- **A learned tuner (RL; DMSConfig [2] for Kafka is the closest broker example).** The question is about *how a tuner is run* (when, how far, at what cost), not which optimizer is best. One Bayesian tuner, SB, is included as a rival because it limits exploration by a safety rule instead of a step size.
- **Context-aware lookup tuning** (load → precomputed config, as in Oboe [13]). Its map would come from Phase 0 and would nearly equal arm O under a load step. It is noted as a §11 follow-up.
- **Netem and cross-layer codec + broker tuning.** These belong to the collaboration proposal (§11), not the first result.

---

## 2. What FrameMQ reports, precisely

All of the following come from [1] and were checked against the published text.

| Mode (Table 2, Camera 2, 60 fps) | Total latency | Reader fps | Jitter | Frame size |
|---|---|---|---|---|
| noOpt, noNetem | 259.74 ms | 9.34 | 2.07 ms | 118.18 KB |
| Opt, noNetem | 358.64 ms | 7.90 | 7.58 ms | 73.29 KB |
| noOpt, Netem | 948.10 ms | 1.67 | 1.12 ms | 125.61 KB |
| Opt, Netem | 521.10 ms | 4.32 | 14.79 ms | 55.17 KB |

Netem means 150 ms delay, 10 ms jitter, 5 % correlation, 1 % loss and a 10 Mbps cap (§6.2.2).

Further details:
- **Objective.** F = F_L + F_Q + F_P + F_C + F_V (Eq. 15). Each term is a weighted squared normalized deviation from a target (Eqs. 10–14), with weights in [0, 10].
  - §4.3 gives (W_L, W_Q, W_P, W_C, W_V) = (3.0, 0.8, 2.5, 4.5, 0.8). §6.2.2 gives W_L = 3.0, W_Q = 1.08.
  - The latency target is 60 ms (§6.2.2). No condition reaches it.
- **Knobs.** x = [Q, C, P, V]: compression quality, chunk count, parallelism/partitions, and resolution level {0, 1, 2}. These are application-side knobs. PSO moves in ℝ⁴, then rounds, snaps and clips to the bounds (§4.3).
- **Control loop.** The optimization manager runs next to the consumer, computes per-frame metrics, and sends new parameters to the producer "for the next frame" (§4.1.1, Figure 3).
- **Not stated in the text:** PSO swarm size, coefficients, iterations, how long each particle is applied, and how "average jitter" is computed. Figure 14 shows two jitters, transmission and total, and Table 2 does not say which it reports. We ask about these in the email (§10).
- **Their reading of the jitter (§6.2.2, §6.4.2).** It is "an expected consequence of the PSO's iterative adjustments", a conscious trade-off.
- **Future work (§7.2).** Threshold-based changes (for example, only if deviation is ≥ 40 %), longer update intervals, dynamic weights (raise W_Q when stable and W_L under congestion), and profiling the abstraction's own cost.

**What Table 2 implies that the paper doesn't discuss.**
- **The jitter numbers come at very different delivered rates.** noOpt-Netem's 1.12 ms is measured at 1.67 reader fps; Opt-Netem's 14.79 ms at 4.32 fps. Jitter between consecutive frames that arrive 600 ms apart does not compare with jitter between frames 230 ms apart. This is why §9 reports delivered rate next to every latency and jitter number.
- **On the clean network the optimizer costs something.** It made total latency 38 % worse, jitter 3.7× worse, and reader fps 15 % lower. FrameMQ's own data shows the cost of running a tuner when nothing needs tuning, which is RQ1's observation, exploration and configuration terms.

**Internal inconsistencies.** Be aware of these; raise them gently in the email, if at all.
- The degraded-network improvement is given as 56 % (587.72 ms) in §1.2, and as 52 % in §6.2.2 and §8. Table 2 implies (948.10 − 521.10)/948.10 ≈ 45 %.
- §6.2.2 says Network-Only latency "exceeds … 1000 ms"; Table 2 gives 948.10 ms.
- Table 3's optimized mean is 591.10 ms against Table 2's 521.10 ms. Table 3's 357.00 ms improvement matches 591.10.
- W_Q is 0.8 in §4.3 and 1.08 in §6.2.2.
- §4.3 says the components are "defined in Equations (7)–(12)"; they are Eqs. 10–14.

---

## 3. Research questions

- **RQ1: Decomposition.** An online tuner adds jitter. How much of it is:
  - observation overhead;
  - reconfiguration transients;
  - exploration (time spent at configurations worse than the final one);
  - the final configuration itself?
- **RQ2: Factors.** Which tuner factor drives that jitter: *when* it acts (always vs triggered), or *how far* it moves (global vs local)? Do the two interact?
- **RQ3: The price of stability.** What do triggered and local tuners give up in time to adapt and in recovery after conditions improve?
- **RQ4: Noise.** How noisy is a per-interval p99 on this machine? Does setting the trigger from that measured noise prevent false triggers, compared with FrameMQ's fixed 40 % rule?

---

## 4. Why mikyu can answer this and FrameMQ's setup cannot

- **Hot knobs with a recorded trajectory.**
  - `max_flush_wait` and `max_flush_bytes` are `MutMutable`. `UpdateQueue` applies them without a restart, and an update does not race appends.
  - Every `series.csv` row records `cfg_max_flush_wait_ns` and `cfg_max_flush_bytes`, sampled on whole seconds of the run clock.
  - Every schedule step is a timestamped `EventView`.
- **Replay.** `--schedule` applies knob changes at fixed times, with no tuner process. A tuner's recorded trajectory can be **replayed open-loop** on the same workload. This is the key to RQ1.
- **The bench is a client.** The tuner is a third process that `Dial`s the same daemon, so its own CPU and its `Metrics` call latency are measurable separately.
- **Coordinated-omission-corrected client latency** is both the ground truth and the tuner's signal. FrameMQ's optimizer also runs beside the client and reads client-side metrics [1]. Broker-side append latency cannot serve: when the broker falls behind, the wait builds up in the client. At 0.9·C with 50 ms / 4 MiB the corrected p99 is 33 s and 44 % of the load is delivered, while each call still takes about 15 ms at p99.

### 4.1 The knobs

On the sync path, two hot knobs act on the same decision in `wal.adaptiveFlush` (`internal/engine/wal.go`):

```go
if pending < maxBytes && linger > 0 {   // maxBytes = max_flush_bytes
    time.Sleep(linger)                  // linger  = max_flush_wait / 8
}
```

- **`max_flush_wait`** sets the flusher's ticker and its linger: how long a staged group waits for company before it is flushed.
- **`max_flush_bytes`** sets when that wait is skipped: once that many bytes are staged, the flusher writes at once.

They are coupled.
- With the bench default of 4 MiB and 1 KiB messages, the threshold is almost never reached, so every flush lingers and `max_flush_bytes` does nothing.
- At 16–256 KiB, groups cross it under load, which bypasses the linger. `max_flush_wait` then matters mainly at low load.

So the expected surface has a ridge or diagonal valley. That is the shape where global search and coordinate-wise local steps behave differently, which RQ2 needs. Under `sync` both knobs take effect immediately. (Under `async`, `max_flush_bytes` resizes the slot channel only at the next segment roll.)

The other mutable knobs are handled as follows:

| Knob | Role here | Why |
|---|---|---|
| `max_cache` | Phase 0 sensitivity row, in mix mode only | It acts on reads, not on produce latency. As a tuned dimension it would tie the result to one workload. |
| `max_segment_age` | Step-response atlas only (0d) | It changes the roll cadence, and each roll drains the WAL under the queue lock. It is a "hot" knob whose cost arrives later, which is evidence for move pricing (charging a tuner for each change), not a tuning target. |
| Retention and task knobs | Out of scope | They change semantics (what is kept, when work is retried), not speed. A performance tuner should not own them. |
| `durability`, `max_segment`, `encryption`, `compaction` | Not tunable online | These are create-only (`MutCreateOnly`). The write-up names them as the one-way decisions a mutability-aware tuner must treat differently, but they are not run. |

---

## 5. Phase 0: calibration (2–3 days, with a go/no-go)

Setup for every Phase 0 run:
- `durability: sync`. Under `async`, the knobs barely act: async slots are sized at WAL build and refreshed only at the next segment roll.
- 1 KiB messages, open loop, a fresh data directory per run.
- 32 workers, 8 messages per call. With one message per call, 32 workers can stage at most 32 KiB, so every `max_flush_bytes` setting above 16 KiB would be flat by construction. At 8 per call a group can reach 256 KiB.
- The driver (`experiment/phase0`) starts its own daemon per run, with latency histograms on, and points the bench at it with remote access. The bench's daemon access picks a random port no other process can learn, and the tuner must dial the same daemon.

**0a. Capacity.** Run closed loop with 32 workers and default knobs, and record the sustained throughput C. All later loads are given as fractions of C: {0.1, 0.25, 0.5, 0.75, 0.9}·C.

**0b. Noise floor.** Run 10 repetitions of static default at 0.5·C, 120 s each, interleaved with other runs, plus 5 with the null tuner observing for a first look at N − S. Report:
- the coefficient of variation of the per-second p99 within a run;
- the spread of run-level p99 across runs;
- the distribution of the 2 s-interval corrected p99, which is the tuner's signal.

These numbers set three things:
- the trigger band (§7.3), from the 99th percentile of the smoothed signal's deviation;
- the primary jitter metric and how many repetitions the main grid needs (§9) [11];
- whether any planned effect is smaller than the noise. If it is, say so.

**0c. Landscape.** Sweep in two dimensions:
- `max_flush_wait` ∈ {0.2, 0.5, 1, 2, 5, 10, 20, 50} ms;
- `max_flush_bytes` ∈ {16, 64, 256, 4096} KiB;
- the five load levels.

**Run length (screen, then confirm).** Truncating the 63 completed 0b/0c runs (`experiment/analysis/trunc.py`) shows what a shorter window costs. The first 5 s of each run are discarded, and the window p99 is the sample-weighted mean of its per-second p99s (median 0.97 of the run's true p99):

| Window (incl. 5 s warm-up) | p99 vs 60 s, p5–p95 | commits/s, p50, CPU vs 60 s | 0c feasibility verdicts that flip (of 48) | Cliff cells caught |
|---|---|---|---|---|
| 20 s | 0.91–1.09 | within 3 % | 2 | 6 of 6, no false alarms |
| 30 s | 0.94–1.08 | within 1.5 % | 1 | n/a |

The cheapest feasible cell at each load is identical at 20, 30 and 60 s. So:
- **Screen** every cell once, for 20 s each (`phase0 plan --landscape-window 20s`). A 20 s p99 is trusted to about ±10 %, so a cell within 10 % of the objective is *undecided*, not feasible or infeasible.
- **Confirm** the winners, the undecided cells and the cliff edges at 30 s with at least 3 repetitions (`--cells`, `--landscape-window 30s`). Only confirmed numbers support claims.
- **Keep the full length** where the quantity needs it: 0b (120 s; per-second jitter and the 2 s-window distribution) and every main-grid run (240 s timeline). A short window cannot show effects that arrive late, so each chosen operating point also gets one 5-minute soak.

With about 16 s of overhead per run, the coarse pass (4 waits × 4 byte limits × 3 loads, 48 runs) takes about 30 min and the full screen (160 runs) about 1½ h. Only 0c and the `max_cache` row are shortened; 0b and 0d keep their lengths.

Record corrected p50/p99, delivered rate, `wal_commits_per_sec`, `wal_commit_records` and `broker_cpu_cores`. From this, build the map *load → cheapest (wait, bytes) whose p99 meets the objective*.

Add a sensitivity row for `max_cache` in mix mode at 0.5·C. It stays out of the search unless it moves p99 by more than the noise floor.

- **Go** if the cheapest feasible point changes with load.
- **Second axis.** If `max_flush_bytes` doesn't move the best point at any load, drop to 1-D. Then the write-up must say the global-vs-local comparison is weak evidence, because one dimension favours local search by construction.
- **No-go** if one point wins everywhere. Then:
  1. add disk interference as a context;
  2. if nothing moves, report "static is enough for this broker". That is a negative result worth a short note, but not this experiment.

**0d. Step-response atlas** (the reconfiguration-cost data). At 0.5·C and 0.9·C, for transitions a→b between neighbouring and distant settings along each axis, and a few diagonal moves:
- hold a for 30 s;
- switch to b with `--schedule`;
- hold b for 30 s.

Measure three things:
- **transient cost**: excess p99 in the 10 s after the switch, against b's steady state;
- **settling time**: seconds until p99 stays within the noise band of b's steady state;
- **asymmetry**: whether a→b differs from b→a.

Run the far moves (`wait-far`, `bytes-far`, the diagonals) and the segment-age changes, with `--atlas-axes`. Near-neighbour moves are left out, because their excess p99 is within noise. Add a handful of `max_segment_age` changes (for example, 1 h → 10 s and back) to see whether a change whose cost lands at the next roll, not at the switch, shows a delayed transient.

This table is the independent check on the switching term in §6. It also sets the tuners' dwell and cooldown times. If transients turn out to be about zero, that is itself a finding: for hot-swappable knobs, the jitter comes from searching, not from switching.

---

## 6. Arms

### Reference arms

| Arm | What | Role |
|---|---|---|
| **S** static default | `max_flush_wait` 10 ms, `max_flush_bytes` 4 MiB (the bench defaults), untouched | FrameMQ's "noOpt" |
| **O** oracle | Best setting per phase from 0c, switched exactly at the disturbance edges by `--schedule` | Upper bound; it knows the future |

### Tuner arms: 2×2 over *when* × *how far*

| | Global (whole range) | Local (trust region around current) |
|---|---|---|
| **Always on** | **GA**: PSO, FrameMQ's method ported (§7.1) | **LA**: continuous safe hill-climb (§7.2) |
| **Triggered** | **GT**: the same PSO, run only while the trigger is on, then holding its gBest | **LT**: hysteresis tuner with a noise-derived trigger (§7.2–7.3) |

GA is FrameMQ's design. LT is the design proposed here. GT is FrameMQ with their §7.2 suggestion applied. LA is "safe but never stops".

### Decomposition ablations (RQ1)

| Arm | What | Isolates |
|---|---|---|
| **N** null tuner | The tuner process runs at GA's control interval and makes the same `Metrics` calls, but never changes anything | Observation overhead = N − S |
| **F** frozen | GA's best configuration at the end of the disturbed window (180 s), from the same repetition and condition, held static for the whole run | Configuration effect = F − S |
| **R** replay | GA's recorded trajectory from each rep, replayed via `--schedule` with **no tuner running** | Switching + exploration = R − F. Feedback/observation interaction = GA − R − (N − S) |

The terms add up to GA − S for any metric, because each is a difference between arms measured in that metric. They are computed within a repetition block (§9), then summarized over blocks, for the interquartile range and for the mean excess over the objective.

The switching + exploration term is split with a **composite** series, E. Each second of R's trajectory is replaced by a per-second p99 drawn from the steady state of that second's configuration and load (nearest measured cell in log space). The cells come from a settings map run in the same VM session as the grid, because absolute p99 differs between hosts: 20 s per setting at the grid's own two loads, with 8 waits at the disturbed load (closer together near the cliff) and 5 at the quiet one, × 4 byte limits, 52 runs in about 25 min. E is what R would look like if every switch were free.

A setting that cannot carry the load has no steady state: its p99 grows for as long as it is held. Its seconds are therefore matched by how long the setting has been held, so exploration pays for the growth while GA sits there, and switching for the backlog the next setting inherits. As a check on the map, the same method is applied to S and F, which never move: it should give back the jitter they measured.

> **exploration** = E − F, the cost of time spent at other configurations.
>
> **switching** = R − E, the cost of moving between them. It includes any backlog a bad configuration leaves behind.

All terms are therefore in the same unit. The atlas (0d) checks the switching term independently: if its transients are near zero, R − E should be too, except after cliff settings.

The same ablations can be run for LT if its jitter is not already near S. Report "not needed" if so.

### Rivals

These run in a follow-up campaign (§10) beside S, GA and LT, and are compared with LT within each repetition block.

| Arm | What | Question |
|---|---|---|
| **W** good fixed setting | 10 ms / 64 KiB, untouched: the cheapest setting within the objective at 0.9·C in Phase 0 | Does a tuner beat one well-chosen setting? |
| **GC** step-capped PSO | GA, but no applied setting is more than one ×√2 step per axis from the one before it (§7.1) | Is GA's jitter due to its jumps, or to PSO itself? GA and GC differ only in the cap. |
| **RS** random search | GA's budget, timing and first six settings, but every later setting is drawn uniformly (§7.1) | Does PSO's structure buy anything? If RS ≈ GA, it doesn't. |
| **SB** safe Bayesian optimization | Always on; keeps to settings its model expects to meet the objective, when it knows any (§7.5) | Does a model of the system make always-on exploration safe? |

**What would count for LT against W,** fixed before the run: fewer seconds over the objective, or fewer commits per second without more seconds over it. If neither interval clears zero, the finding is that a good fixed setting is enough for these loads.

### Optional

- **LM** model-decided local tuner: LT with a general-purpose decision model choosing each move (§7.6). It asks whether the model picks better moves than LT's rule. It is run only after the main grid.

---

## 7. The tuners

A small Go program in `experiment/tuner/`. It imports only the public `mikyu` package, which `.go-arch-lint.yml` enforces. It refuses to run against a daemon without latency histograms rather than read zeros.

Each control interval (2 s; a `Metrics` call took 95–150 ms at p99 on the development laptop; re-measure on the VM) it:
1. reads the interval's rows from the bench's `series.csv`, which gains one complete row per second. The interval's p99 is the sample-weighted mean of its per-second corrected p99s; the delivered share is `produce_msgs_per_sec` / `offered_msgs_per_sec`;
2. takes a `Metrics` snapshot for the cost side, `wal_commits_per_sec`;
3. decides;
4. calls `UpdateQueue(ctx, name, mikyu.WithMaxFlushWait(...), mikyu.WithMaxFlushBytes(...))` if needed.

It writes `tuner.csv` (columns in §7.4).

The search space is 2-D, in log space: `max_flush_wait` ∈ [0.2 ms, 50 ms] × `max_flush_bytes` ∈ [16 KiB, 4 MiB]. Both axes are normalized to [0, 1] in log space, so a step means the same on either. It falls back to 1-D if 0c finds the second axis flat.

### 7.1 Global: PSO (GA, GT)

- **Fitness:** FrameMQ's form [1].
  - W_L·((p99 − L_t)/L_t)²
  - \+ W_C·((cost − C_t)/C_t)², where cost is `wal_commits_per_sec`.
  - W_L = 3.0 as in [1]. W_C = 4.5, the weight [1] gives its most heavily weighted resource term. L_t is the objective (§9). An interval that completes no calls scores worst. C_t is S's median `wal_commits_per_sec` at 0.5·C (489 in 0b), measured in the same session, so both targets are fixed before any tuner runs.
- **Swarm and coefficients:** 6 particles; inertia 0.7, cognitive and social 1.5 [7, 8]. Positions are clamped to bounds. Particles start scattered uniformly and at rest, and the swarm moves once all 6 are scored.
- **Memory:** each particle keeps its last 3 scores (`--pso-remember`). Textbook PSO keeps the best score forever, so after a load change it would still trust a setting that was only good at the old load. [1] doesn't say what it does.
- **Timing:** each particle is applied for one dwell, 2 s to settle and 2 s measured, so an iteration takes 24 s and a run holds 10. The swarm runs continuously. In 0d most moves cost nothing measurable in that time; leaving the cliff takes 8–9 s, and that backlog counts against the particles that follow, as it would on any live system. The values [1] leaves unstated are ours, and are stated as such.
- **GC only:** the cap applies to the live system, not just to each particle's velocity. Particles are tried one after another, so capping velocity alone would still jump from one particle to the next. A particle is moved to the nearest point within one step per axis of the current setting, scored there, and its velocity becomes the move it really made. A step may change both axes at once, where LT's changes one.
- **RS only:** when the swarm would move, all six positions are drawn afresh. Scores expire as GA's do. With the same seed, RS and GA try the same first six settings.
- **GT only:** the swarm stays idle in Hold. Entering Adapt scatters a new swarm over the whole range, as GA's is, with one particle at the current setting; a swarm seeded near the current setting would change "how far" as well as "when". On returning to Hold (§7.3) GT applies gBest. Because the fitness can prefer a setting that slightly misses the objective, gBest may trigger the next search.

### 7.2 Local: safe hill-climb (LA, LT)

- **Step:** coordinate-wise, ×√2 or ÷√2 along one axis at a time. Each move tries the axis whose last move helped most, and alternates on a tie. Coordinate steps are deliberately honest about local search's weakness on a diagonal valley: from 4 MiB, `max_flush_bytes` has eight steps that change nothing.
- **Trust region:** every trial is one step from the last good setting, in the spirit of SafeOpt [9] and OnlineTune [3].
- **Direction:** the first move under violation shortens `max_flush_wait`, from the 0c map (under load, less linger).
- **Judging a move:** 2 s to settle, then the median of three intervals, 8 s in all. One interval is too noisy: its p99 varies by 3 to 80 % within a steady run, a median of three by 1 to 12 %. A move is kept if it meets the objective or lowers p99. When either setting fails to carry the load, the delivered share decides instead, because a growing backlog raises p99 whatever the setting.
- **Safety:**
  - A worse move is undone and the other direction on that axis tried; after 2 worse moves the tuner goes back to the last good setting and measures it afresh.
  - A cheaper move that misses the objective, or any move that stops carrying the load, is undone at once.
  - Hard bounds.
  - An **unsafe interval** is a 2 s window where p99 exceeds the objective *because of* a tuner move, i.e. the objective was met in the window before the move. Unsafe intervals are counted, after OnlineTune's "unsafe recommendations" [3].
- **LA:** whenever the objective is met it tries a cheaper step (longer wait or more bytes), and whenever it is missed a faster one, forever.

### 7.3 Trigger (GT, LT)

- **Baseline:** the median interval p99 over the last 60 s spent in Hold, once there are 5 intervals. It is frozen while adapting, so a lasting degradation cannot become the new normal, and starts afresh on returning to Hold. The window expires, as BBR's filter does [5], but it is a median and not a minimum: a minimum sits below ordinary noise, so a steady system would look violated most of the time.
- **Violation:** any of
  - signal > objective (§9);
  - signal > baseline × (1 + δ);
  - delivered share < 95 %.
- **Hysteresis:** leave Hold after k consecutive violations; return to Hold after k intervals that meet the objective and deliver the load. The baseline test plays no part in returning: in the pilot, even a good setting's p99 was 14 to 17 % higher at 0.9·C than at 0.25·C, so waiting for a quiet load's baseline could mean searching for good.
- **Two rules, compared (RQ4).** Both use the same baseline, so they differ only in threshold and persistence:

| Rule | Signal | δ | k | False triggers per 4 min at 0.5·C | Same, with the objective test | Time to detect the cliff |
|---|---|---|---|---|---|---|
| **δ_noise** | median of the last 3 intervals | 20 % | 2 | 0.4 | 3.0 | 4 s |
| **δ_40**, FrameMQ's §7.2 rule | single interval | 40 % | 1 | 1.8 | 15.6 | 2 s |

  The right-hand columns replay the tuner's own trigger over the 15 runs of 0b (26 min of signal) and 6 atlas switches into 20 ms / 4 MiB at 0.9·C (`go test ./experiment/tuner -run Phase0 -v`). At 0.5·C the objective sits only 10 % above S's own p99 by construction, inside ordinary noise, so there the objective test fires far more often than the baseline test. The conditions therefore start from 0.25·C (§8), where S has more room: 9.3 ms against 11.9. δ_noise is the 99th percentile of the smoothed signal's deviation (18 %, `experiment/analysis/trigger.py`), rounded up. These are calibration figures: the band was chosen on the same data, and the cliff is an easy target. The grid's steady and step runs are the test.
- **Relax path (LT only):** after 30 s in Hold with the median interval p99 below 0.9 × objective, take one step cheaper, and revert at once if that step misses the objective. It never goes cheaper than the setting LT started with: 0c shows that a quiet load hides the cliff, so a wait that looks free at 0.25·C can fail to carry 0.9·C. LA has no such limit, so its cheaper moves can cross the cliff.
- The trigger pauses while a cheaper step is judged and while a failed one settles, so LT does not react to its own test.

### 7.4 What the tuner records about itself

A tuner's cost lands in three places, each measured differently:

| Cost | Where it lands | How it's measured |
|---|---|---|
| Its own process | Tuner | Cumulative CPU-seconds (user + system) and peak RSS, read every tick with `getrusage` / `GetProcessTimes`. Rates are diffed in analysis, as the bench does. It is a small per-OS file in `experiment/tuner/`, because the tuner imports only the public `mikyu` package and so cannot reuse `internal/bench/host_*.go`. |
| Load on the broker | Daemon | Every `Metrics` call makes the broker build a full snapshot. The tuner can't see this from its side; arm N measures it as broker CPU and p99, N − S. |
| Contention | The shared machine | Bench, daemon and tuner share one VM, so tuner CPU is CPU the broker loses. Report cores per process, and pin processes to separate cores if 0b shows contention. |

`tuner.csv` columns, one row per control interval:
- `wall_ns`: UNIX nanoseconds at the start of the interval. Analysis maps this onto the bench's series clock through `result.json`'s `StartedAt`, so "the tuner moved at 66 s" and "p99 spiked at 67 s" line up exactly.
- `metrics_ns`: how long the `Metrics` call took.
- `samples`, `p99_ns`, `delivered`: the interval's calls, corrected p99 and delivered share, from the bench's `series.csv`.
- `broker_p99_ns`: the broker's `append_duration` p99 for the interval, from diffed buckets. It is recorded for comparison and never used to decide.
- `signal_p99_ns`, `baseline_ns`, `commits_per_sec`, `state`, `decision`, `wait_ns`, `bytes`: what it saw and what it did.
- `fitness`, `best_wait_ns`, `best_bytes`: the score of the setting this interval measured, and the best setting the swarm remembers, or a local tuner's last good one. Arm F reads the latter at 180 s.
- `update_ns`, `update_error`: how long `UpdateQueue` took, when there was one, and its error if it failed. A failed `Metrics` call also writes a row, with state `error`.
- `cpu_user_s`, `cpu_sys_s`, `peak_rss_bytes`: cumulative own usage.

This is also the measurement FrameMQ §7.2 lists as missing ("profile the CPU and memory usage" of the abstraction).

### 7.5 Safe Bayesian optimization (SB)

SafeOpt [9] in its form with a separate safety constraint [16]: minimize commits per second subject to p99 ≤ L_t.

- **Models:** two Gaussian processes, one for ln(p99 / L_t) and one for ln(commits/s), over the two knobs and the log of the offered load. The load is a context [17], as in OnlineTune [3], so what was safe at a quiet load counts for less at a heavy one, and is remembered when that load returns. Nothing expires.
- **Candidates:** every setting a whole number of ×√2 steps from the starting one.
- **Safe set:** candidates whose upper bound (mean + 2 standard deviations) meets the objective. SB holds the least certain one that could be the cheapest, or whose reading could prove another setting safe.
- **Nothing known to be safe,** which is what a load step does to the default: SB takes the setting within one step per axis that could be fastest, a shorter wait first on a tie.
- **Readings:** GA's timing, 2 s to settle and 2 s measured; a held setting is read every 2 s. A reading is capped at 4 × L_t, and one that delivers under 95 % of the load counts as the cap.
- **Model settings:** squared-exponential kernels fitted to Phase 0's 48 landscape runs by marginal likelihood (`experiment/analysis/gp.py`). For latency: amplitude 1, length 0.4 of the search range, 1.0 in log load. For commits: 1, 0.4 and 2. Reading noise is 0.1, close to the 0.12 measured in 0b.

### 7.6 Optional: a decision model picks the move (LM)

LM keeps LT's trigger (δ_noise), step size, trust region, cooldown, revert rule and relax path. Only the choice of move differs, so LM − LT isolates the decider.

- **Model:** Gemini Decision 2 (`gemini-decision-2`) through the Decisions API [14]. It returns a probability for each listed option, not a number.
- **Question:** one `choice` with five options: wait up, wait down, bytes up, bytes down, stay.
- **Input:** JSON text holding the last 15 control intervals. Each row has the setting, p99, commits per second, appends in the interval, the move made and the change in p99 since the previous row. The changes are computed in code, as the API's documentation advises for numeric comparisons.
- **Budget:** under 1,600 input tokens per request, which keeps one call per 2 s interval inside the free tier's per-minute token limit.
- **Recorded:** model ID, option probabilities and call latency for every decision. The API documents no seed or repeatability setting.
- **Cost:** the tuner's CPU and memory are reported as in §7.4, since a remote decider still spends client CPU on the call and polls the broker the same way.
- **Key:** read from `GEMINI_API_KEY` on the VM, never committed.

---

## 8. Conditions

The timeline for every run is **240 s**: 60 s baseline, 120 s disturbed, 60 s recovery. Every condition starts at 0.25·C.

| Condition | Disturbance | Tests |
|---|---|---|
| **steady** | none | Overhead and hunting on a quiet system. This is FrameMQ's noOpt/noNetem cell, where their optimizer cost them latency. |
| **step** | `--schedule 60s:rate=0.9C,180s:rate=0.25C` from 0.25·C | Adapting and recovering |
| **noise** | A second sync bench on another data directory on the same disk, from 60 s to 180 s | The resource degrades under the same load (the netem analogue) |
| **ramp** | Rate rises linearly from 0.25·C to 0.9·C over 120 s, in 5 s steps | Slow drift that hysteresis may lag. This is the case most likely to make triggered tuners look bad, included on purpose. |

steady vs {step, noise} mirrors FrameMQ's 2×2.

---

## 9. Measurement and reporting

**Objective.** L_t = 1.1 × the median p99 of S at 0.5·C, measured at the start of each VM session, because the disk's fsync tail differs between hosts. For the 0b runs that gives 11.9 ms, which S meets at 0.25·C and 0.5·C and misses at 0.9·C by about 12 % (median 13.4 ms over the 7 Phase 0 runs that hold S there, 12.7 to 15.2). On a faster host the margin at 0.9·C can be within noise (5.1 ms against 5.0 ms), so the pilot (§10) checks it.

Every number is reported per arm × condition: the median over repetitions with a 95 % bootstrap CI. **Delivered rate is always shown next to latency.**

- **Latency:** corrected p50 and p99, and the worst 1 s p99 during the disturbance.
- **Jitter.** The bench records per-second percentiles, not FrameMQ's per-frame latencies, so no definition here is their exact metric. All are computed over the disturbed window (60–180 s, also for steady), so the load change itself does not count as jitter.
  - **Primary: the interquartile range of per-second p99.** It measures the ordinary second-to-second spread and ignores spikes that fill less than a quarter of the window.
  - **Spikes, always shown beside it, and the one to read for how spikes divide between exploration and switching** (each second adds to a mean, while an interquartile range jumps once spikes fill a quarter of the window): the mean excess of per-second p99 over the objective, and the number of seconds above it.
  - **Secondary:** the mean absolute difference between consecutive per-second p50s, and the standard deviation of per-second p99.

  The primary metric is chosen by what the noise floor lets us detect (80 % power, two-sided 5 %, ten 0b runs, `experiment/analysis/review.py`):

  | Metric | CV across runs | Smallest change 5 reps detect | Reps to detect 20 % |
  |---|---|---|---|
  | Interquartile range of p99 | 0.13 | 23 % | 7 |
  | Mean absolute difference of p50 | 0.19 | 34 % | 14 |
  | Standard deviation of p99 | 0.67 | 119 % | 177 |

- **Adaptation:** time to adapt at each edge, measured as the seconds until p99 has been within the objective for 5 s in a row.
- **Tuner designs (the 2×2):** each choice's effect as a factor, from logarithms paired within blocks, with their interaction.
- **Rivals:** each rival minus LT, paired within blocks: seconds over the objective, mean excess, IQR and commits/s. For GA, GC and RS also the median fitness of the settings tried in each half of the disturbed window, which shows whether the search learns.
- **Safety:** the number of unsafe intervals (2 s intervals over the objective that follow a move made while within it, up to the next move or the first good interval, leaving out moves whose interval holds a load change), and SLO-violating seconds overall.
- **Configuration moves:** how many, and the total normalized log-distance travelled, per axis and overall.
- **Cost:**
  - broker: `wal_commits_per_sec` and CPU per message;
  - tuner (§7.4): CPU cores, peak RSS, `Metrics` and `UpdateQueue` latency;
  - polling: broker CPU and p99 for N − S.

### Methodology

- **Run order:** runs are grouped in repetition blocks, each holding every arm × condition once. Order within a block is random [10], with one constraint: GA runs before the F and R runs that depend on it. Drift (thermal state, SSD garbage collection, background work) then spreads across arms rather than landing on one.
- **Data directory:** fresh for each run, on one disk.
- **Free space:** recorded per run. It affects SSD write latency.
- **Repetitions:** 5, which detects a change of about 23 % in the primary metric; 7 where a contrast needs 20 % [11]. An effect below that is reported as not resolved, not as absent.
- **Where runs happen:** every run that feeds a plot or a claim runs on the VM, so the hardware, kernel and filesystem match. Dry runs of the driver and tuner may run on a laptop, and stay in their own campaign directories, never in the analysed set. Arms are interleaved (A B A B), because the VM can land on a different physical host after each deallocation and absolute p99 shifts with it (about 2–4 ms on one host against 8–11 ms on another for the same cell); compare arms only within a session.
- **Platform:** one Azure Linux VM for Phase 0 and the whole grid, with data on its local SSD. The VM size, kernel and disk are stated with the results. fsync differs a lot between Linux (`fdatasync`), Windows (`File.Sync`) and macOS (`F_FULLFSYNC`).
- **Artifacts:** all scripts, raw `series.csv`, `result.json` and `tuner.csv` are kept in `experiment/runs/` (ignored by git except each campaign's manifest). Finished campaigns are committed compressed under `experiment/results/`, with one summary row per run.

### Deliverables

Figures 2 and 3 on the load step are the main ones; the rest are supporting (`figures.py --all`).

1. **Decomposition figure (RQ1).** One waterfall of jitter per condition: S → +configuration (F) → +exploration (E) → +switching (R) → +running the tuner (observation and feedback, GA − R) → total GA. Drawn for the mean excess over the objective; `grid.py` reports the interquartile range too, and both without the overloaded seconds (§12). Terms that lower it step back.
2. **Factorial figure (RQ2/RQ3).** Mean excess over the objective: one dot per repetition and the median, one row per arm. Seconds over the objective, time to adapt and the CIs are in `grid.py`'s report.
3. **Time series (FrameMQ Fig. 9 style).** Per-second p99 and `cfg_max_flush_wait` for the median runs of S, GA and LT, with the disturbance shaded.
4. **Landscape and paths.** The settings map at each load, shaded by whether p99 is within the objective, over it, or over ten times it, with the settings GA and LT visited drawn on it. This shows directly whether local search stalls on a valley that PSO crosses.
5. **Step-response atlas.** The transient cost of each a→b switch, one dot per load.
6. **Table** in the style of FrameMQ's Table 2.

### Expected outcomes and what each would mean

- **Exploration dominates the decomposition, and LT is close to GA on adaptation while far lower on jitter.** This is the headline: the jitter is the price of global search on a live system. Their §7.2 threshold fixes "when", but "how far" matters at least as much.
- **The configuration term dominates (F ≈ GA).** PSO converged somewhere jittery. Then the fitness function, not the tuner design, needs to change: add jitter as a term, or use their dynamic weights.
- **The switching term dominates.** Reconfiguration has a real cost even for "hot" knobs. That argues for tuners that charge themselves for each move.
- **Triggered tuners lose badly on the ramp.** Report it. It bounds where the remedy works.
- **δ_40 false-triggers on the steady condition and δ_noise doesn't, or the reverse.** That is a direct, concrete answer to FrameMQ's §7.2 proposal.

---

## 10. Schedule

| Days | Work |
|---|---|
| 1–3 | Phase 0 (0a–0d), run scripts, go/no-go |
| 4–5 | Tuner skeleton: dial, signal, CSV, own CPU; arms N, S, O, F, R wired through `--schedule` |
| 6–7 | PSO (GA, GT) and the local tuner (LA, LT); smoke test on step |
| 8 | Pilot, one VM session: recalibrate C, the objective and the trigger band, pick the disturbed load, then S, GA, F and R on step, 2 reps. Go on only if both gates below pass |
| 9 | Disk-noise and ramp scripts; recalibration, settings map and full grid, all in one VM session |
| 10–11 | Analysis, figures, one-page write-up |
| 12 | Email: the decomposition figure, two sentences of findings, and our questions (PSO settings, jitter definition) |

**Load check.** Before the pilot's grid runs, S and 10 ms / 64 KiB (the cheapest setting within the objective at 0.9·C in Phase 0) each run twice for 60 s at 0.9·C and 0.95·C, in the same session. The disturbed load is the lightest one at which every S run misses the objective as gate 1 below asks, and every run of the other setting meets it while delivering at least 95 %. The first condition leaves the tuner something to fix, the second shows that a fix exists. If neither load fits, the session stops before the grid. Wherever this plan says 0.9·C for the step or the ramp, the grid uses the load picked here.

**Pilot gates** (`experiment/analysis/pilot.py`), fixed before the pilot runs:

1. S misses the objective during the step: in every repetition its median second's p99 over the disturbed window is above the objective, so S is late more often than not, and a single stall can't pass the gate. How far above is not part of the gate: S's p99 rises only about 20 % from 0.5·C to 0.9·C, and a load heavy enough for a wide miss makes S's own jitter erratic, which hides GA's. This gate was settled on calibration runs of fixed settings, before any GA run on the VM. In those runs S at 0.9·C is over the objective in 73 % of seconds, against 11 to 13 % for 10 ms / 64 KiB, and the 7 Phase 0 runs at 0.9·C pass too.
2. GA's jitter stands clear of S's: every GA run has a larger interquartile range than every S run, and the mean is at least 36 % larger, the smallest change 2 repetitions detect at a CV of 0.13.

**Workload check, before the rivals** (`experiment/analysis/shift.py`). A tuner is only worth having where W fails and another setting works, so one short VM session looks for such a case. Six settings are held still, 2 runs of 45 s each: 10 ms with 4 MiB (S), 64 KiB (W) and 16 KiB, and 5, 2 and 0.5 ms with 4 MiB. Each workload's loads are fractions of its own capacity, measured with S in the same session:

| Workload | Loads | Why W might fail |
|---|---|---|
| 32 producers, 1 KiB messages | 1.0, 1.1, 1.2 | heavier than the load W was picked at |
| 32 producers, 128-byte messages | 0.95 | at most about 40 KiB can wait at once, so 64 KiB is never reached and W acts like S |
| 4 producers, 1 KiB messages | 0.95 | at most about 34 KiB can wait at once, likewise |

The objective comes from S at the usual workload, as in §5. A run meets it if its median second's p99 is within it and at least 95 % of the load is delivered. A setting works if both runs meet it and fails if neither does; anything else is unclear and gets more runs before it counts. The rivals then run on the workloads where W fails and another setting works. If there are none, the finding is that one good setting was enough for every workload tried.

**Rivals.** One further VM session: S, W, GA, GC, RS, SB and LT on step and ramp, 5 repetitions, 70 runs, about 5 h plus recalibration. The ramp is a weak test of W, because it never exceeds the step's load; the workloads from the check above are the strong one.

**Grid size.** 11 arms × 4 conditions × 5 reps × 4 min ≈ 15 h. That is two nights, or one night if `ramp` is dropped.

**Minimum viable version.** Phase 0 plus arms S, N, F, R, GA and LT on `steady` and `step` only, 5 reps: about 4 h of grid runs, on top of about 3½ h (coarse 0c) or 5½ h (full) for Phase 0. That already answers RQ1 and gives the headline comparison.

---

## 11. Later, to propose to the Hiroshima group rather than do first

- Netem over remote access on Linux, with [1]'s profile, so the results compare directly with theirs.
- Cross-layer tuning: FrameMQ's optimizer driving codec knobs *and* mikyu's broker knobs as one search space, compared against two separate tuners.
- Context-aware lookup (Oboe-style [13]) built from the Phase 0 map, as a no-search arm.
- Jitter as a fitness term, and their dynamic weights.

---

## 12. Threats to validity

- **One cloud VM's local SSD.** The host is shared and the VM may be noisy. 0b quantifies the noise, interleaving spreads drift across arms, and the results are not generalized to other disks or operating systems.
- **Two knobs on the broker, versus four application knobs in [1].** Fewer dimensions favour local search, so a win for LT on two knobs says less about four. If 0c drops the search to 1-D, the RQ2 global-vs-local result is reported as weak evidence.
- **Broker knobs, versus application knobs in [1].** The claim is about how a tuner is run, which transfers across domains. The specific numbers don't.
- **The cliff is partly mikyu's own.** At 50 ms, and at 20 ms / 4 MiB under 0.9·C, the fixed linger caps what 32 workers can deliver. A global search that visits it pays heavily, which could decide the exploration term alone. The decomposition is therefore also reported without the seconds spent there or draining the backlog afterwards: those in which the client owes more than 25 ms of load, and the one after each.
- **The tuner reads the metric it is judged on.** This favours every tuner arm equally over what a broker-only tuner could do, and matches [1]'s placement.
- **Per-second percentiles, not per-frame latency.** Jitter definitions differ from [1]'s, which [1] does not state. Every comparison is within this experiment.
- **PSO settings [1] leaves unstated are our choices.** They are stated, and RS and GC check that the conclusions don't hinge on PSO specifics.
- **GA's and GT's fitness doesn't treat the objective as a limit.** It is [1]'s form, which penalizes distance from both targets, so a slightly late setting with the right number of commits wins. At 0.9·C, 10 ms / 256 KiB (12.8 ms, 417 commits/s) scores 0.11, while the cheapest setting that meets the 11.9 ms objective, 10 ms / 64 KiB (10.8 ms, 698), scores 0.85. GA can therefore settle just above the objective by design. LT treats it as a limit, so their times within the objective don't compare like for like; the configuration term (F − S) shows the effect.
- **LT was refined on what 0c and the pilot showed, and on a made-up queue** (`experiment/tuner/climb_test.go`), before any run of it on the VM: how a move is judged, when it stops, and the limit on relaxing. FrameMQ's search got no such care beyond what [1] states, except for expiring its memory.
- **W has hindsight, and the load is picked to suit it.** It is the best of Phase 0's settings near the step's load, and the load check keeps only a load at which W meets the objective. The comparison therefore favours W: it stands for an operator who has already measured this system. The ramp tests it at other loads, all below that one.
- **SB is told the offered load; the other tuners see only the delivered share.** Its models are also fitted to Phase 0 on the same queue. Both favour SB.
- **SB and LT treat the objective as a limit; GA, GC and RS use [1]'s fitness.** Compare SB with LT, and GC and RS with GA. Across those groups the goal differs as well as the search.
- **R makes each of GA's moves in two updates.** GA changes both knobs in one `UpdateQueue`; a schedule changes one key at a time. R therefore spends about a millisecond per move at a mixed setting (one update took 1.1 ms on the VM), and pays for one more update.
- **R replays GA's trajectory open-loop.** If GA's moves depended on transient state that replay does not reproduce, R − F slightly misattributes. The GA − R residual reports how much.

---

## References

[1] A. Twabi, Y. Ding, T. Kondo. "A Platform-Agnostic Publish–Subscribe Architecture with Dynamic Optimization." *Future Internet* 17(9):426, 2025. doi:10.3390/fi17090426. https://www.mdpi.com/1999-5903/17/9/426

[2] Z. Kang, Y. D. Barve, S. Bao, A. Dubey, A. Gokhale. "DMSConfig: Automated Configuration Tuning for Distributed IoT Message Systems Using Deep Reinforcement Learning." arXiv:2302.09146, 2023.

[3] X. Zhang, H. Wu, Y. Li, J. Tan, F. Li, B. Cui. "Towards Dynamic and Safe Configuration Tuning for Cloud Databases." SIGMOD 2022. doi:10.1145/3514221.3526176. arXiv:2203.14473.

[4] J. Freischuetz, K. Kanellis, B. Kroth, S. Venkataraman. "TUNA: Tuning Unstable and Noisy Cloud Applications." EuroSys 2025. doi:10.1145/3689031.3717480. arXiv:2503.01801.

[5] N. Cardwell, Y. Cheng, C. S. Gunn, S. Hassas Yeganeh, V. Jacobson. "BBR: Congestion-Based Congestion Control." *ACM Queue* 14(5), 2016.

[6] T. Schmied, D. Didona, A. Döring, T. Parnell, N. Ioannou. "Towards a General Framework for ML-based Self-tuning Databases." arXiv:2011.07921, 2021.

[7] J. Kennedy, R. Eberhart. "Particle Swarm Optimization." *Proc. IEEE ICNN*, 1995.

[8] Y. Shi, R. Eberhart. "A Modified Particle Swarm Optimizer." *Proc. IEEE ICEC*, 1998.

[9] Y. Sui, A. Gotovos, J. Burdick, A. Krause. "Safe Exploration for Optimization with Gaussian Processes." ICML 2015.

[10] T. Mytkowicz, A. Diwan, M. Hauswirth, P. F. Sweeney. "Producing Wrong Data Without Doing Anything Obviously Wrong!" ASPLOS 2009.

[11] T. Kalibera, R. Jones. "Rigorous Benchmarking in Reasonable Time." ISMM 2013.

[12] J. L. Hellerstein, Y. Diao, S. Parekh, D. M. Tilbury. *Feedback Control of Computing Systems.* Wiley, 2004.

[13] Z. Akhtar et al. "Oboe: Auto-tuning Video ABR Algorithms to Network Conditions." SIGCOMM 2018.

[14] Google. "Gemini Decisions API." https://aistudio.google.com/docs/decisions-api

[15] Mandarapu, Kunkunuru. "Group Commit Self-Clocks." arXiv:2606.18187, 2026 (preprint, not peer reviewed).

[16] F. Berkenkamp, A. Krause, A. P. Schoellig. "Bayesian Optimization with Safety Constraints: Safe and Automatic Parameter Tuning in Robotics." arXiv:1602.04450.

[17] A. Krause, C. S. Ong. "Contextual Gaussian Process Bandit Optimization." NIPS 2011.

Related, used for framing but not cited in the design: D. Chen, S. Henning, K. Matteussi, R. Rabiser, "Performance Optimization in Stream Processing Systems: Experiment-Driven Configuration Tuning for Kafka Streams," HotCloudPerf 2026, arXiv:2603.04027; P. Chen, J. Gong, T. Chen, "Accuracy Can Lie: On the Impact of Surrogate Model in Configuration Tuning," IEEE TSE 2025, doi:10.1109/TSE.2025.3525955.
