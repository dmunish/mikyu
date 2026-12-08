# Bench Resource Metrics — Implementation Plan

**Goal:** a bench run says, unambiguously and on every OS, what the engine cost in CPU and memory under the load it was given, second by second and as one comparable summary, so `bench compare` can rank configs by cost and not only by throughput.

**Scope:** `internal/bench`, `internal/bench/result`, `internal/ui/benchview`, and three fixes in the shared metrics surface (`internal/node` runtime source, `internal/metrics` health and exposition, `internal/ui/metricsview`) that the bench must not build on top of.

**Status:** implemented on `metrics` (§7). Where the build departs from the plan:

- **The node reports CPU in cores, not percent.** `ProcessView.CPUPercent` became `CPUCores` (`cpu_cores`), the same unit as the bench columns, and the *collector* computes it per tick from cumulative seconds; `RuntimeSource` keeps no baseline at all. On-demand snapshots report the last tick's value. Health divides by `GOMAXPROCS` (the CPU the process may use, cgroup-aware since Go 1.25), so a saturated 2-CPU container on a 64-core host still warns. The `mikyu_process_cpu_percent` gauge is gone: `rate()` over `mikyu_process_cpu_seconds_total` gives cores over any window.
- **Linux current RSS reads `/proc/self/statm`** on every call, not the 5 s-cached `/proc/self/status` scan.
- **GC CPU is a runtime estimate advanced only at the end of each GC cycle,** so `broker_gc_cpu_cores` is lumpy second to second; the window's `gc_cpu_share` is exact over many cycles. The share divides by the OS-reported process CPU and is clamped to 1.
- **`result.json` splits the summary into `BrokerResources` and `ClientResources`** instead of one struct with broker-only fields; `cpu_ns_per_msg` and `gc_cpu_share` exist only on the broker.
- **The window's edges are two extra `Metrics` calls** at `beginMeasure`/`endMeasure`, outside the timed window. Peaks come from measure-phase series rows (plus the edge readings for memory).
- **`CurrentVersion` is 3:** v2 was published on `main`.
- **The bench's own `HostStats` shrank to cumulative CPU seconds and peak RSS;** the unused VSZ, FD, and thread readers and the 1 s cache are gone.

---

## 0. Findings — why the current columns cannot just be extended

1. **CPU percent has an arbitrary window.** `cpuPercent` ([runtime_source.go:269](internal/node/runtime_source.go)) keeps one process-wide baseline. The collector's own 1 s tick and every on-demand `Metrics` call (the bench observer, `mikyu metrics`) each reset it, so `broker_cpu_percent` is "CPU since whoever sampled last" — often a few milliseconds.
2. **Percent of what.** It is `100 · dCPU / dWall`: percent of *one core*, never divided by the core count. It runs 0–1200 % on a 12-core M2 Pro, yet the Prometheus help says "0-100" ([exposition.go:236](internal/metrics/exposition.go)) and node health goes critical above 95 % ([state.go:186](internal/metrics/state.go)) — one busy core on twelve reads as critical.
3. **RSS means different things per OS.** macOS and Linux report `getrusage` `Maxrss` — the *peak* since start ([runtime_source_unix.go](internal/node/runtime_source_unix.go), [host_posix.go](internal/bench/host_posix.go)); Windows reports the *current* working set. `mikyu_process_rss_bytes` and the `metrics --detail` rss row inherit this.
4. **RSS is the wrong memory signal for this engine.** Closed segments are `mmap`ed, so pages read count toward RSS although they are reclaimable file cache. RSS grows with data read, not with anything a knob controls.
5. **GC pause percentiles are cumulative since process start**, so a window's behaviour is invisible in them; and Go's GC is mostly concurrent, so its real cost is CPU, not stop-the-world time.
6. **Embedded access is one process.** The engine and the load generator share it, so broker CPU includes generating the load.

## 1. Principles

- **CPU in cores** — CPU-seconds per wall second. 2.5 cores means the same thing on every machine.
- **The bench diffs cumulative counters itself** (CPU seconds, GC CPU seconds) against its previous row. It never consumes a rate or percent someone else computed over an unknown window.
- **Memory = what the Go runtime holds from the OS** (`/memory/classes/total` − `/memory/classes/heap/released`). Identical on every OS, excludes mapped segment pages, and is what `max_cache` and batching actually move.
- **Columns name roles, not processes.** `broker_*` is whatever process hosts the engine; `client_*` is the load generator and exists only when it is a separate process.
- **Each column answers one question no other column answers, and never misleads.** Width is free in a CSV; ambiguity is not.

## 2. `series.csv`

**Remove:** `broker_cpu_percent`, `broker_rss_bytes`, `client_cpu_percent`.

**Add (four):**

| Column | Unit | Source | Question it answers |
|---|---|---|---|
| `broker_cpu_cores` | cores | Δ(`CPUSecondsUser` + `CPUSecondsSys`) / Δt from the snapshot | What does this load cost the engine? |
| `broker_gc_cpu_cores` | cores | Δ(`/cpu/classes/gc/total:cpu-seconds`) / Δt | How much of that is GC — driven by cache and batch sizes? |
| `broker_mem_bytes` | bytes | `Heap.Sys − Heap.Released` | How much memory does the engine hold? |
| `client_cpu_cores` | cores | Δ(bench process CPU seconds) / Δt | Did the generator saturate before the broker? Absent under embedded access. |

Net: 28 → 29 columns. Considered and rejected: live heap (the footprint follows it plus GC headroom — one memory line tells the story), GC cycles/s and GC pause ms/s (GC CPU subsumes both and is what tuning moves), sys-CPU cores (commit rate and records per commit already show syscall behaviour), per-second RSS (finding 4).

The first row after the baseline, a row whose snapshot failed, and a client column under embedded access are **absent** (empty cell), never zero. `CurrentVersion` stays 2 only if nothing has been published on v2; otherwise bump to 3 — the header check already rejects a mismatched series.

## 3. `result.json` — a `Resources` summary

Computed over the **measure phase only** (populate and drain excluded), from the cumulative counters at the phase boundaries — not by averaging rows.

```go
type ResourcesView struct {
    Broker *ProcessResources `json:"broker,omitempty"`
    Client *ProcessResources `json:"client,omitempty"` // nil under embedded access
}
type ProcessResources struct {
    CPUCoresMean   float64 `json:"cpu_cores_mean"`
    CPUCoresPeak   float64 `json:"cpu_cores_peak"`    // max over series rows
    CPUNSPerMsg    float64 `json:"cpu_ns_per_msg"`    // broker only
    GCCPUShare     float64 `json:"gc_cpu_share"`      // GC CPU / total CPU, broker only
    MemPeakBytes   int64   `json:"mem_peak_bytes"`    // runtime-held, max over rows
    PeakRSSBytes   int64   `json:"peak_rss_bytes"`    // OS-reported, includes mapped segment pages
}
```

- **`cpu_ns_per_msg` is the headline**: broker CPU ns over the window ÷ messages written (produce, mix) or messages read (consume). Each message is written once and read once, so in mix it is the cost per message through the queue. It ranks configs at equal throughput.
- `MetricsView` gains `Resources *ResourcesView`. Recovery runs carry none.
- Embedded runs add the note: "broker resources include the load generator; use --access daemon to separate them".

## 4. Views

- **`bench show`**: one `resources` row — `broker 2.4 cores (peak 3.1) · 1.8µs/msg · GC 6% · mem 182 MiB · client 0.9 cores`.
- **`bench compare`**: rows for broker cores (mean), CPU per message, GC share, peak memory, client cores; marked when they differ like every other row.
- **`bench plot`**: nothing new — the columns come from the table.

## 5. Shared metrics fixes (land first)

1. **CPU window and unit** — `RuntimeSource` keeps its own previous sample and computes `CPUPercent` per collector tick against *all cores* (`/ (dWall · NumCPU)`), so 0–100 holds, the help text is true, and the health thresholds mean "machine busy". On-demand `Metrics` calls read the cumulative seconds and never move the baseline.
2. **RSS split** — `ProcessView` gets `RSSBytes` (current: Linux `VmRSS` from the `/proc/self/status` read that already exists, Windows `WorkingSetSize`; 0 = unavailable on macOS) and `PeakRSSBytes` (Linux/macOS `Maxrss`, Windows `PeakWorkingSetSize`). Exposition: `mikyu_process_rss_bytes` (current, omitted when unavailable) and `mikyu_process_peak_rss_bytes`. `metrics --detail` shows both, "–" when current is unavailable.
3. **GC CPU** — read `/cpu/classes/gc/total:cpu-seconds` into a new `GCView.CPUSeconds` (cumulative); exposed as `mikyu_gc_cpu_seconds_total`.

Also: bench `HostStats` drops the per-call `CPUPercent` and `cpuBaseline`; it returns cumulative CPU seconds and peak RSS, and the observer diffs.

## 6. Tests

- **runtime source**: CPU percent stays within 0–100 under a busy loop on all cores; an on-demand snapshot between two ticks does not change the next tick's percent; peak RSS ≥ current RSS where both exist.
- **health**: one saturated core on an N-core host (N > 1) is not critical.
- **exposition**: promlint and `TestExpositionCoversSnapshot` cover the new fields; the current-RSS series is absent when unavailable.
- **observer**: CPU cores from fabricated cumulative seconds (2 CPU-seconds over 1 s → 2.0); first row absent; client columns absent under embedded and present under daemon access; GC cores from fabricated GC seconds; mem = Sys − Released.
- **summary**: `Resources` uses the measure-phase boundaries only (a populate-phase burn does not count); `cpu_ns_per_msg` divides by written messages in produce/mix and read messages in consume; recovery has no `Resources`.
- **views**: golden summary regenerated; compare marks a differing CPU per message; plot lists the new keys in its unknown-metric error.
- **integration**: a daemon-access produce run reports both broker and client resources with plausible values (> 0 cores, mem > 0).

## 7. Commits

Each builds and passes on its own:

1. `[fix] metrics: compute process CPU per collector tick against all cores`
2. `[fix] metrics: split current and peak RSS so every OS reports the same thing`
3. `[feat] metrics: expose cumulative GC CPU seconds`
4. `[feat] bench: per-second CPU cores, GC CPU, and runtime memory with a measure-window resource summary`
5. `[docs] AGENTS.md: record the resource columns and the CPU and RSS semantics`

## 8. Running it on the M2 Pro

Use `--access daemon` for anything about resources, so broker numbers exclude the generator; `client_cpu_cores` near the client's `GOMAXPROCS` means the generator, not the broker, was the limit. Compare configs at the same offered rate (`--rate`) and read `cpu_ns_per_msg` and `mem_peak_bytes` side by side in `bench compare`.
