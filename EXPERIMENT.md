# Experiment plan: where does online-tuning jitter come from, and what removes it?

Branch: `tune`. This plan replaces `tune/experiment-plan.md`, which is local and not in git. It keeps that plan's design and its findings from the code, and adds four ideas taken from the tuning literature (§1).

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

## 1. What changed from the first plan, and why

| First plan | This plan | Inspired by |
|---|---|---|
| One question: triggered tuner vs always-on PSO | Two questions. Where does the jitter come from (a decomposition), and which design factor causes it (a factorial) | The confounding in FrameMQ's Table 2, and the closed-loop stability gap (landscape gap 3) |
| Ablation D (frozen gBest) separates searching from configuration | Adds **R (replay)** and **N (null tuner)**. Together with F, they split observation, switching, exploration and configuration costs | Tuner overhead as a first-class metric (gap 7) |
| Tuner arms C (PSO) and E (triggered hill-climb) differ in two ways at once | A **2×2 of the tuner factors**: always/triggered × global/local. Each factor's effect is measured on its own | Safe exploration: OnlineTune [3], SafeOpt [9] |
| Reconfiguration cost not measured | **Step-response atlas** in Phase 0: for each knob transition a→b and each load, the transient spike, settling time and asymmetry | Reconfiguration cost ignored (gap 1); classic control step response [12] |
| Trigger threshold chosen by hand (k = 3) | The trigger threshold comes from a **measured noise floor**. FrameMQ's own "≥ 40 % deviation" rule is tested as a second setting | TUNA [4] on noise; FrameMQ §7.2 [1] |
| Absolute load levels (10k … 200k msg/s) | Loads are **fractions of measured sync capacity** | Phase 0 runs showed `sync` on this laptop cannot hold 20k msg/s with 8 workers (5k with 32 workers worked) |
| 5 reps, fixed run order | Repetitions sized from the noise floor, **randomized interleaved run order**, bootstrap CIs | Mytkowicz et al. [10], Kalibera & Jones [11] |
| — | **Budget-matched random search** as a sanity baseline for PSO (optional) | Schmied et al. [6]: random search was within 4 % of BO/RL |

The ideas considered and **left out**, with the reason:
- **A learned or Bayesian tuner (BO, RL; DMSConfig [2] for Kafka is the closest broker example).** The question is about *how a tuner is run* (when, how far, at what cost), not which optimizer is best. The literature says the field needs evaluation more than another optimizer.
- **Context-aware lookup tuning** (load → precomputed config, as in Oboe [13]). Its map would come from Phase 0 and would nearly equal arm O under a load step. It is noted as a §11 follow-up.
- **Netem and cross-layer codec + broker tuning.** These belong to the collaboration proposal (§11), not the first result.

---

## 2. What FrameMQ reports, precisely

All of the following come from [1].

| | Total latency | Jitter |
|---|---|---|
| noOpt, noNetem | 259.74 ms | 2.07 ms |
| Opt, noNetem | 358.64 ms | 7.58 ms |
| noOpt, Netem | 948.10 ms | 1.12 ms |
| Opt, Netem | 521.10 ms | 14.79 ms |

These are Table 2, Camera 2 at 60 fps. Netem means 150 ms delay, 10 ms jitter, 5 % correlation, 1 % loss and a 10 Mbps cap (§6.2.2).

Further details:
- **Objective.** F = Σ Wᵢ((xᵢ − tᵢ)/tᵢ)², Eq. 15. The weights are (W_L, W_Q, W_P, W_C, W_V) = (3.0, 0.8, 2.5, 4.5, 0.8) in §4.3, but §6.2.2 gives W_Q = 1.08. The latency target is 60 ms, which no condition reaches.
- **Knobs.** Compression quality, chunk count, parallelism, and resolution level. These are application-side knobs.
- **Not stated in the text** (Algorithm 1 is an image): PSO swarm size, coefficients, iteration timing, how long each particle is applied, and how jitter is defined. We ask about these in the email (§10).
- **Future work (§7.2).** Threshold-based updates (for example, act only when deviation is ≥ 40 %), longer update intervals, dynamic weights, and profiling the cost of the abstraction layer.

> Checking note: the PSO and Table 2 details above came from a second reading of the paper; recheck them against the PDF before quoting them in the email. There are also small internal inconsistencies to be aware of:
> - The degraded-network improvement is given as 52 % in the abstract and 56 % in §1.2, while Table 2 implies about 45 %.
> - Table 3's optimized mean (591.10 ms) differs from Table 2's.
>
> Raise these gently in the email, if at all.

---

## 3. Research questions

- **RQ1: Decomposition.** An online tuner adds latency variance. How much of it is:
  - observation overhead;
  - reconfiguration transients;
  - exploration (time spent at configurations worse than the final one);
  - the final configuration itself?
- **RQ2: Factors.** Which tuner factor drives that variance: *when* it acts (always vs triggered), or *how far* it moves (global vs local)? Do the two interact?
- **RQ3: The price of stability.** What do triggered and local tuners give up in time to adapt and in recovery after conditions improve?
- **RQ4: Noise.** How noisy is a per-interval p99 on this machine? Does setting the trigger from that measured noise prevent false triggers, compared with FrameMQ's fixed 40 % rule?

---

## 4. Why mikyu can answer this and FrameMQ's setup cannot

- **Hot knobs with a recorded trajectory.**
  - `max_flush_wait` and `max_flush_bytes` are `MutMutable`. `UpdateQueue` applies them without a restart. Since `26aefe6` they no longer race appends.
  - Every `series.csv` row records `cfg_max_flush_wait_ns` and `cfg_max_flush_bytes`, sampled on whole seconds of the run clock since `aacae53`.
  - Every schedule step is a timestamped `EventView`.
- **Replay.** `--schedule` applies knob changes at fixed times, with no tuner process. A tuner's recorded trajectory can be **replayed open-loop** on the same workload. This is the key to RQ1.
- **The bench is a client.** The tuner is a third process that `Dial`s the same daemon, so its own CPU and its `Metrics` call latency are measurable separately.
- **Coordinated-omission-corrected client latency** is the ground truth. The tuner never sees it; it sees only broker metrics, which is realistic.

---

## 5. Phase 0: calibration (2–3 days, with a go/no-go)

Setup for every Phase 0 run:
- `durability: sync`. Under `async`, the knobs barely act: async slots are sized at WAL build and refreshed only at the next segment roll.
- 1 KiB messages, open loop, daemon access, and a fresh data directory per run.

**0a. Capacity.** Run closed loop with 32 workers and default knobs, and record the sustained throughput C. All later loads are given as fractions of C: {0.1, 0.25, 0.5, 0.75, 0.9}·C.

**0b. Noise floor.** Run 10 repetitions of static default at 0.5·C, 120 s each, interleaved with other runs. Report:
- the coefficient of variation of the per-second p99 within a run;
- the spread of run-level p99 across runs;
- the distribution of the broker-side 2 s-window p99, which is the tuner's signal.

These numbers set three things:
- the trigger band (§7.3), as the 95th percentile of within-run 2 s-window deviation;
- how many repetitions the main grid needs to detect a 20 % change in jitter [11];
- whether any planned effect is smaller than the noise. If it is, say so.

**0c. Landscape.** Run every combination of `max_flush_wait` ∈ {0.2, 0.5, 1, 2, 5, 10, 20, 50} ms and the five load levels, 60 s each. Record corrected p50/p99, delivered rate, `wal_commits_per_sec`, `wal_commit_records` and `broker_cpu_cores`. From this, build the map *load → cheapest setting whose p99 meets the objective*.

- **Go** if the cheapest feasible setting changes with load.
- **No-go** if one setting wins everywhere. Then:
  1. add `max_flush_bytes` as a second axis;
  2. add disk interference as a context;
  3. if nothing moves, report "static is enough for this broker". That is a negative result worth a short note, but not this experiment.

**0d. Step-response atlas** (new; the reconfiguration-cost data). At 0.5·C and 0.9·C, for each transition a→b between neighbouring and distant settings:
- hold a for 30 s;
- switch to b with `--schedule`;
- hold b for 30 s.

Measure three things:
- **transient cost**: excess p99 in the 10 s after the switch, against b's steady state;
- **settling time**: seconds until p99 stays within the noise band of b's steady state;
- **asymmetry**: whether a→b differs from b→a.

This table gives the cost of each move, which the switching term in §6 needs. It also sets the tuners' dwell and cooldown times. If transients turn out to be about zero, that is itself a finding: for hot-swappable knobs, the jitter comes from searching, not from switching.

---

## 6. Arms

### Reference arms

| Arm | What | Role |
|---|---|---|
| **S** static default | `max_flush_wait` 10 ms, untouched | FrameMQ's "noOpt" |
| **O** oracle | Best setting per phase from 0c, switched exactly at the disturbance edges by `--schedule` | Upper bound; it knows the future |

### Tuner arms: 2×2 over *when* × *how far*

| | Global (whole range) | Local (trust region around current) |
|---|---|---|
| **Always on** | **GA**: PSO, FrameMQ's method ported (§7.1) | **LA**: continuous safe hill-climb (§7.2) |
| **Triggered** | **GT**: PSO that runs only while the objective is violated, then holds its gBest | **LT**: hysteresis tuner with a BBR-style floor (§7.2–7.3) |

GA is FrameMQ's design. LT is the design proposed here. GT is FrameMQ with their §7.2 suggestion applied. LA is "safe but never stops".

### Decomposition ablations (RQ1)

| Arm | What | Isolates |
|---|---|---|
| **N** null tuner | The tuner process runs at GA's control interval and makes the same `Metrics` calls, but never changes anything | Observation overhead = N − S |
| **F** frozen | GA's final configuration (median over reps from the steady condition), held static | Configuration effect = F − S |
| **R** replay | GA's recorded trajectory from each rep, replayed via `--schedule` with **no tuner running** | Switching + exploration = R − F. Feedback/observation interaction = GA − R − (N − S) |

The switching + exploration term is split using the atlas (0d):

> **predicted switching cost** = Σ over R's moves of the atlas transient cost for that move.
>
> **exploration** = the remainder, i.e. time spent at configurations whose steady state is worse than F's.

The same ablations can be run for LT if its jitter is not already near S. Report "not needed" if so.

### Optional

**RS** random search, budget-matched to GA (the same number of configurations evaluated per iteration). This is the sanity baseline from [6]. If RS ≈ GA, PSO's structure buys nothing here.

---

## 7. The tuners

A small Go program in `experiment/tuner/` (committed on this branch; `tune/` stays private). It imports only the public `mikyu` package.

Each control interval (2 s; the observer's `Metrics` p99 was 95–150 ms after the off-lock seal work) it:
1. takes a snapshot;
2. computes the queue's `append_duration` p99 for the interval by **diffing cumulative buckets** (the snapshot's `Recent` window is 30–60 s, too slow);
3. decides;
4. calls `UpdateQueue(ctx, name, mikyu.WithMaxFlushWait(...))` if needed.

It writes `tuner.csv` with: t, signal, state, decision, applied value, `Metrics` latency, and its own CPU.

The knob is searched in log space within [0.2 ms, 50 ms]. The search can be extended to 2-D with `max_flush_bytes` if 0c says so.

### 7.1 Global: PSO (GA, GT)

- **Fitness:** FrameMQ's form [1].
  - W_L·((p99 − L_t)/L_t)²
  - \+ W_C·((cost − C_t)/C_t)², where cost is `wal_commits_per_sec` or broker CPU per message.
  - W_L = 3.0 as in [1]. W_C = 4.5, the weight [1] gives its most heavily weighted resource term. L_t is the objective from 0c. C_t is the cost at F.
- **Swarm and coefficients:** 6 particles; inertia 0.7, cognitive and social 1.5 [7, 8]. Positions are clamped to bounds.
- **Timing:** each particle is applied for one dwell (atlas settling time + 2 s measurement), and runs continuously. The values [1] leaves unstated are ours, and are stated as such.
- **GT only:** the swarm stays idle in Hold. Entering Adapt re-seeds the swarm around the current setting. When the objective has been met for k intervals, GT applies gBest and returns to Hold.

### 7.2 Local: safe hill-climb (LA, LT)

- **Step:** ×√2 or ÷√2 in log space.
- **Trust region:** at most 2 steps from the last-known-good setting, in the spirit of SafeOpt [9] and OnlineTune [3].
- **Direction:** the first move under violation comes from the 0c map (under load, less linger). Keep a move if p99 improved; otherwise reverse.
- **Cooldown:** wait the atlas settling time after each move.
- **Safety:**
  - Revert to last-known-good after 2 worsening moves.
  - Hard bounds.
  - An **unsafe interval** is a 2 s window where p99 exceeds the objective *because of* a tuner move, i.e. the objective was met in the window before the move. Unsafe intervals are counted, after OnlineTune's "unsafe recommendations" [3].
- **LA:** after each settled move it tries the cheaper direction, forever.

### 7.3 Trigger (GT, LT)

- **Signal:** the median of the last 3 interval p99s.
- **Floor:** the minimum p99 over a 60 s sliding window, which expires so the floor can rise (after BBR's min-RTT filter [5]).
- **Band:** the objective counts as met while p99 ≤ min(objective, floor + δ).
- **Hysteresis:** leave Hold after k consecutive violations; return to Hold after k intervals in band.
- **Two settings of δ, compared (RQ4):**
  - **δ_noise:** from 0b, the 95th percentile of within-run 2 s deviation, with k = 3;
  - **δ_40:** FrameMQ's §7.2 rule, deviation ≥ 40 % of the floor, with k = 1.
- **Relax path (LT only):** after 30 s at p99 < 0.5 × objective, take one step cheaper, and revert at once if that step violates.

---

## 8. Conditions

The timeline for every run is **240 s**: 60 s baseline, 120 s disturbed, 60 s recovery.

| Condition | Disturbance | Tests |
|---|---|---|
| **steady** | none | Overhead and hunting on a quiet system. This is FrameMQ's noOpt/noNetem cell, where their optimizer cost them latency. |
| **step** | `--schedule 60s:rate=0.9C,180s:rate=0.25C` from 0.25·C | Adapting and recovering |
| **noise** | A second sync bench on another data directory on the same disk, from 60 s to 180 s | The resource degrades under the same load (the netem analogue) |
| **ramp** | Rate rises linearly from 0.25·C to 0.9·C over 120 s, in 5 s steps | Slow drift that hysteresis may lag. This is the case most likely to make triggered tuners look bad, included on purpose. |

steady vs {step, noise} mirrors FrameMQ's 2×2.

---

## 9. Measurement and reporting

Every number is reported per arm × condition: the median over repetitions with a 95 % bootstrap CI. **Delivered rate is always shown next to latency.**

- **Latency:** corrected p50 and p99, and the worst 1 s p99 during the disturbance.
- **Jitter, three definitions, all stated.** The bench records per-second percentiles, not FrameMQ's per-frame latencies, so neither of the first two is their exact metric:
  1. the mean absolute difference between consecutive per-second p50s;
  2. the standard deviation of per-second p99;
  3. the variance used in the RQ1 decomposition, which is additive. This is the variance of per-second p99 around the arm's own run mean.
- **Adaptation:** time to adapt at each edge, measured as the seconds until p99 has been within the objective for 5 s in a row.
- **Safety:** the number of unsafe intervals, and SLO-violating seconds overall.
- **Configuration moves:** how many, and the total log-distance travelled.
- **Cost:** `wal_commits_per_sec`, broker CPU per message, tuner CPU, and the tuner's `Metrics` latency.

### Methodology

- **Run order:** all runs are randomized and interleaved across arms and conditions [10], so drift (thermal state, SSD garbage collection, background work) spreads evenly rather than landing on one arm.
- **Data directory:** fresh for each run, on one disk.
- **Free space:** recorded per run. It affects SSD write latency.
- **Repetitions:** the count comes from 0b, with a minimum of 5 [11].
- **Platform:** one machine for the whole grid, stated up front. fsync differs a lot between Windows (`File.Sync`), Linux (`fdatasync`) and macOS (`F_FULLFSYNC`).
- **Artifacts:** all scripts, raw `series.csv`, `result.json` and `tuner.csv` are kept in `experiment/runs/` (raw runs ignored by git; a manifest and the summary table committed).

### Deliverables

1. **Decomposition figure (RQ1).** One stacked bar of jitter per condition: S → +observation (N) → +configuration (F) → +switching (atlas) → +exploration (R) → total GA.
2. **Factorial figure (RQ2/RQ3).** Jitter against time to adapt, one point per tuner arm and condition, with CIs. Read it as a trade-off frontier.
3. **Time series (FrameMQ Fig. 9 style).** Per-second p99, `cfg_max_flush_wait`, and delivered rate for S, GA and LT, with the disturbance shaded.
4. **Step-response atlas.** A heatmap of transient cost over a→b at each load.
5. **Table** in the style of FrameMQ's Table 2.

### Expected outcomes and what each would mean

- **Exploration dominates the decomposition, and LT is close to GA on adaptation while far lower on jitter.** This is the headline: the jitter is the price of global search on a live system. Their §7.2 threshold fixes "when", but "how far" matters at least as much.
- **The configuration term dominates (F ≈ GA).** PSO converged somewhere jittery. Then the fitness function, not the tuner design, needs to change: add jitter as a term, or pick their dynamic weights.
- **The switching term dominates.** Reconfiguration has a real cost even for "hot" knobs. That argues for move-pricing tuners (landscape direction B).
- **Triggered tuners lose badly on the ramp.** Report it. It bounds where the remedy works.
- **δ_40 false-triggers on the steady condition and δ_noise doesn't, or the reverse.** That is a direct, concrete answer to FrameMQ's §7.2 proposal.

---

## 10. Schedule

| Days | Work |
|---|---|
| 1–3 | Phase 0 (0a–0d), run scripts, go/no-go |
| 4–5 | Tuner skeleton: dial, signal, CSV, own CPU; arms N, S, O, F, R wired through `--schedule` |
| 6–7 | PSO (GA, GT) and the local tuner (LA, LT); smoke test on step |
| 8 | Disk-noise and ramp scripts; full grid overnight |
| 9–10 | Analysis, figures, one-page write-up |
| 11 | Email: the decomposition figure, two sentences of findings, and our questions (PSO settings, jitter definition) |

**Grid size.** 11 arms × 4 conditions × 5 reps × 4 min ≈ 15 h. That is two nights, or one night if `ramp` and `RS` are dropped.

**Minimum viable version.** Phase 0 plus arms S, N, F, R, GA and LT on `steady` and `step` only, 5 reps: about 4 h of runs. That already answers RQ1 and gives the headline comparison.

---

## 11. Later, to propose to the Hiroshima group rather than do first

- Netem over remote access on Linux, with [1]'s profile, so the results compare directly with theirs.
- Cross-layer tuning: FrameMQ's optimizer driving codec knobs *and* mikyu's broker knobs as one search space, compared against two separate tuners.
- Context-aware lookup (Oboe-style [13]) built from the Phase 0 map, as a no-search arm.
- Jitter as a fitness term, and their dynamic weights.

---

## 12. Threats to validity

- **One laptop SSD under Windows.** fsync latency is noisy and platform-specific. 0b quantifies the noise, and the results are not generalized across operating systems.
- **One knob (maybe two) on the broker, versus four application knobs in [1].** The claim is about how a tuner is run, which transfers across domains. The specific numbers don't.
- **Per-second percentiles, not per-frame latency.** Jitter definitions differ from [1]'s, which [1] does not state. Every comparison is within this experiment.
- **PSO settings [1] leaves unstated are our choices.** They are stated, and RS checks that the conclusions don't hinge on PSO specifics.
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

Related, used for framing but not cited in the design: D. Chen, S. Henning, K. Matteussi, R. Rabiser, "Performance Optimization in Stream Processing Systems: Experiment-Driven Configuration Tuning for Kafka Streams," HotCloudPerf 2026, arXiv:2603.04027; P. Chen, J. Gong, T. Chen, "Accuracy Can Lie: On the Impact of Surrogate Model in Configuration Tuning," IEEE TSE 2025, doi:10.1109/TSE.2025.3525955.
