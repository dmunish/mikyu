# Metrics Audit — Implementation Plan

**Goal:** every metric Mikyu records is correct, appears once under one name, means the same thing in the snapshot, the UI, Prometheus, and the bench, and answers a question an operator actually asks — measured against Kafka/Burrow, NATS JetStream, RabbitMQ, SQS, Redpanda, and the Prometheus/OpenTelemetry conventions.

**Scope:** `internal/metrics`, `internal/engine` (metrics, WAL), `internal/queue/taskqueue`, `internal/queue/logqueue`, `internal/server`, `internal/node`, `internal/manager`, `internal/ui/metricsview`, and the bench's node-side readers.

**Status:** in progress on `metrics`.

---

## 1. Bugs — metrics that are dead or lie

| # | Finding | Where |
|---|---|---|
| 1 | **`Backpressure.QueueFullEvents`, `Backpressure.RetryBudgetDrops`, `Consumers.ParkedDequeue`, `Consumers.DequeueParkEvents` are never written.** The task counters land in `Counters`/`Gauges`, nothing copies them into the typed views. So the two `present(...)` health signals never fire, the queue card shows 0, and Prometheus exports `mikyu_queue_backpressure_queue_full_events_total 0` beside `mikyu_queue_queue_full_events_total 37`. | `snapshot.go`, `state.go` |
| 2 | **`QueueView.Groups` is never populated.** Group lag health, the group exposition, and the queue card's groups table are unreachable. | nothing writes it |
| 3 | **`log/x` and `task/x` share one metrics scope.** `Registry.Scope(name)` is keyed by bare name, so their `appends` add into one counter and `mergeScopes` attaches all instruments to one of the two views. A queue named `server` merges with the server scope. In Prometheus, two `queue="x"` series fail the gather. | `engine/manager.go`, `node/catalog.go` |
| 4 | **Task health uses the wrong numerator.** `max_in_flight` bounds `len(active)`, but health grades `InFlight / MaxInFlight`. A queue refusing every enqueue (all tasks scheduled, none leased) reads healthy. | `state.go` |
| 5 | **Health on cumulative counters is sticky forever.** One queue-full event ever → "degraded" until restart. | `state.go` |
| 6 | **`WALByteFill` is batching, not backpressure.** On the sync path pending bytes climb toward `max_flush_bytes` before every group commit, so a busy healthy queue samples anywhere in 0..1 and flaps warn/critical. | `wal.go` |
| 7 | **Histograms top out at 1 s and `Max` is a bucket bound.** Fetch/dequeue long-polls (≤5 min), `dequeue_wait` (delayed tasks), slow fsyncs all report "1 s" as p99/p999/max. p999 from 13 buckets is noise. | `instruments.go`, all `*DurationBounds` |
| 8 | **Every snapshot percentile is lifetime-cumulative** — queue histograms, GC pause, scheduler latency, lock waits. The UI and the GC-pause health signal show "p99 since start". The bench already does it right (`track.tick` diffs). | collector, `runtime_source.go` |
| 9 | **Rate windows are wrong.** `computeRates` diffs against `latest`, which every on-demand `Snapshot()` also overwrites, so polling `/api/metrics` between ticks shrinks the window and jitters rates. | `collector.go` |
| 10 | **`messages` gauge is `publishedOffset`**, not a stored count: ignores retention, counts checkpoint records on task queues, ≈ `last_offset`. Help says "Messages stored in the queue". `Totals.Messages` sums it. | `engine/metrics.go` |
| 11 | **Server ops missing / duplicated:** archive, schema, shutdown, logs, auth have no counter; the hand-written preregister list has `op_dead_letter_ack` twice; no error counters at all. | `server/metrics.go`, `node/metrics.go` |
| 12 | **Server metrics are exported as a queue** (`mikyu_queue_connections{queue="server"}`, `mikyu_queue_op_*`), and only when per-queue export is on — TopN can cut them. | `exposition.go` |
| 13 | **`Totals.Queues` counts internal/server scopes as queues**; `Storage.Queues` doesn't. Two disagreeing "queue count" metrics. | `collector.go` |

`TestExpositionCoversSnapshot` passes despite #1/#2 because it checks exported, not populated.

## 2. Pure duplication in the exposition

The same reading reaches Prometheus under several names:

- `wal_block_events_total` = `producers_block_events_total` = `backpressure_producer_blocks_total` (3×)
- `fetch_park_events_total` = `consumers_fetch_park_events_total` = `backpressure_consumer_parks_total` (3×)
- `wal_blocked_producers` = `producers_blocked_on_wal`; `in_flight_appends` = `producers_in_flight`; `in_flight_reads` = `consumers_in_flight`; `parked_fetch` = `consumers_parked_fetch`
- `storage_size_bytes` = `totals_bytes`; `storage_cache_hits/misses` = sum of per-queue
- `*_per_second` gauges duplicate `rate()` over the counters (a Prometheus anti-pattern)

**Rule:** typed views (`Producers`/`Consumers`/`Backpressure`/`Tasks`) are the snapshot/UI shape; each instrument is exported exactly once; `TotalsView` goes.

## 3. Verdicts per metric

**Log / engine**

| Metric | Verdict |
|---|---|
| `appends`, `reads` | **Rename** → `records_in`, `records_out` (pairs with `bytes_in/out`, Kafka MessagesIn/BytesIn) |
| `bytes_in`, `bytes_out`, `segments`, `size_bytes`, `last_offset`, `min_offset`, `segment_rolls` | Keep |
| `messages` | **Remove** (wrong, #10; `last_offset − min_offset` is the real count) |
| `group_commits` | **Rename** → `offset_commits` ("group commit" already means WAL batching here) |
| `cache_hits/misses` | Keep per queue; node aggregate kept (per-queue export is opt-in) |
| `fetch_park_events`, `parked_fetch` | Keep once (SQS empty receives / NATS `num_waiting`) |
| `in_flight_append/read` | Keep once; low value at 1 s sampling |
| `key_index` | Keep, only for `compaction: keys` queues |
| `append_duration`, `read_duration` | Keep with fixed buckets |

**WAL**

| Metric | Verdict |
|---|---|
| `wal_flushes` | **Rename** → `wal_commits` (matches bench `wal_commits_per_sec`) |
| `wal_flush_duration` | **Evolve:** split write vs fsync (Kafka LogFlushTime) |
| `wal_pending` (records, sync only) | **Replace** with `wal_unflushed_bytes` + `wal_unflushed_age_seconds` on both paths — the async loss window |
| `committed/flushed/pending_bytes` | Keep two of three (`pending` = diff) |
| `wal_block_events`, `wal_blocked_producers`, `WALChannelFill` | Keep once |
| `WALByteFill` | Keep as batching efficiency, **out of health** |

**Task**

| Metric | Verdict |
|---|---|
| `enqueues`, `dequeues`, `acks`, `nacks`, `extends`, `enqueue_duration` | Keep |
| `retry_budget_drops` | **Rename** → `dead_lettered_total` (they go to DLQ, not dropped) |
| `dlq_overflow` | **Rename** → `dead_letters_dropped_total`, **critical** health — the only real data-loss counter, absent from health today |
| `task_stalls` | **Rename** → `lease_expirations_total` (NATS `num_redelivered`); grade by rate |
| `queue_full_events` | **Rename** → `enqueue_rejections_total` |
| `dlq_acks` | **Rename** → `dead_letter_acks_total` |
| `dequeue_wait` | **Rename** → `delivery_delay_seconds` (due→delivered; excellent, needs hour-scale buckets) |
| `dequeue_park_events`, `parked_dequeue` | Keep ("zero waiting workers + growing backlog") |
| `in_flight_enqueue` | Remove |
| `active`, `in_flight`, `dead_letters` | Keep (`active` is what the bound limits) |
| `scheduled` | **Replace** with `ready` + `delayed` (SQS/RabbitMQ split; `scheduled` = active − in_flight) |
| `dirty`, `checkpoint_lsn` | Remove; `checkpoint_lag` covers it; add `checkpoint_age_seconds` |
| `schedule_heap`, `uncheckpointed` | Demote to debug |

**Server / node**

| Metric | Verdict |
|---|---|
| `op_<name>` / `op_<name>_duration` | **Evolve** → `mikyu_server_ops_total{op,code}`, `mikyu_server_op_duration_seconds{op}`, generated from `opLabels`; exclude long-poll park time from fetch/dequeue |
| `connections`, `connections_rejected` | Keep, move to `mikyu_server_*` |
| `VSZBytes` | **Remove** (Go arena reservations + mmapped segments make it meaningless) |
| `Heap.Idle`, `Heap.TotalFree`, `Stack/Metadata Sys` | Remove (derivable / low value); keep `Inuse`, `Sys`, `Released`, `Objects`, `TotalAlloc` |
| GC pause / scheduler / lock percentiles | Keep, **windowed** (#8); drop lock P50 |
| `OpenFDs` | Keep, **add fd limit** (`process_max_fds`) |
| `CPUCores`, `Rates` | Keep in snapshot for UI/health; never export |
| `TotalsView` | **Remove** |

## 4. Gaps — what comparable systems have and Mikyu lacks

Ranked by operator value:

1. **Age of the oldest ready task** — SQS ApproximateAgeOfOldestMessage, *the* task-queue alarm.
2. **Populate `Groups` with offset lag and time lag** (records carry timestamps: `now − ts(record at committed offset)`). Grade Burrow-style — lag growing over the history window — not `lag/high_water`, which is scale-dependent.
3. **Hold time and lease utilization** — dequeue→ack histogram and hold/lease. Says directly whether the lease is sized right.
4. **Retention pinning** — bytes/offsets kept alive by `TruncateFloor` (a group or in-flight task pinning retention) and who pins it.
5. **Errors by op and wire code** (Kafka ErrorsPerSec), `corrupt_records_total` (CRC + decrypt), auth/TLS failures.
6. **Data-dir free space** (RabbitMQ disk alarm; `ErrDiskFull` exists, its approach is unobservable).
7. **Retention/compaction work:** segments deleted, bytes reclaimed, compaction runs and duration.
8. **WAL writer info** — `ring|iocp|pool` as an info series.
9. **Recovery:** last open duration, records replayed, torn tails truncated.
10. **Zero-copy:** bytes sent via sendfile vs copied.

## 5. Structural changes

- **A `metrics.Table`, mirroring `spec.Table`:** one row per metric (name, type, unit, help, kind applicability) drives registration, snapshot routing, exposition, UI labels, and bench column names. A test requires each row to be emitted exactly once and populated by some source. Kills #1, #2, #11, and §2 by construction.
- **Bounded labels in the registry** (`kind`, `op`, `code`, `reason`). Fixes #3 (scope key becomes `kind/name`) and replaces name-encoded dimensions.
- **Exponential buckets 1 µs→1 h and a true atomic max** (the bench's bounds, or Prometheus native histograms).
- **Windowed snapshot views, cumulative Prometheus:** snapshot rates and percentiles come from the history ring (tick-to-tick diffs); Prometheus keeps raw cumulative values.
- **Health with reasons and windows:** event signals graded on their rate over the last N ticks; `mikyu_queue_health{reason}`; data-loss (DLQ drops), faults, and disk space as critical.
- **One vocabulary across bench and node** (`wal_commits` vs `wal_flushes`, `stored_bytes` vs `size_bytes` today).

## 6. Order

1. **Correctness:** #1–#6 and #11–#13.
2. **`metrics.Table` + labels + deduplication** (renames land here).
3. **Buckets + windowed views** (#7–#9).
4. **Gap metrics,** starting with oldest-task age and group time lag.
