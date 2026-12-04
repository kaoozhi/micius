# Phase 2 — Kafka-buffered ingestion (learning plan)

Status: draft — awaiting review

Vocabulary follows `GLOSSARY.md`. Decisions with lasting weight: `docs/adr/0001`, `docs/adr/0002`.

## Why this phase exists

Micius is a portfolio project. Phase 2 is the vehicle for **hands-on Kafka**; Phase 2.5 for **hands-on Kubernetes**. You implement everything; Claude explains concepts, answers questions, and reviews your code (see "Working Style" in `CLAUDE.md`).

Every step below has the same shape:

- **Learn** — concepts to understand before writing code. Ask Claude to explain any of them.
- **Explore** — a hands-on experiment that makes the concept visible. No project code yet.
- **Build** — what to implement, stated as behaviour, not code.
- **Check yourself** — questions you should be able to answer afterwards. Good review prompts.
- **Done when** — how you prove it works.
- **Portfolio** — what to capture for the write-up.

## Goal

Replace the planned in-process write buffer with a Kafka **Ingest topic**. A **Load simulator** stands in for a fleet of on-prem **Agents** publishing **Ingest batches**; a Go **Consumer** group appends each batch to the storage engine and commits offsets only after `Append` returns. Delivery is at-least-once; duplicates collapse by **Point identity**.

- **Stage A (this plan, Docker Compose)** — Kafka fundamentals, ending at the Phase 2 gate.
- **Stage B (Phase 2.5, later)** — Kubernetes, autoscaling, chaos and the cloud demo.

## Settled decisions

| Area | Decision |
|---|---|
| Broker | Apache Kafka, KRaft mode, single broker, replication factor 1 |
| Topics | `ingest`: 16 partitions, retention 24 h or 5 GB. `ingest.dlq`: 1 partition |
| Message | One **Ingest batch** = protobuf `AppendRequest`, key = agent id, lz4 |
| Batch flush | 1,000 points or 500 ms, whichever first |
| Producer | `acks=all`, idempotent producer |
| Consumer | One `Append` per record; commit after `Append` returns; exponential backoff; after 5 failed attempts → `ingest.dlq`, then commit |
| Guarantee | At-least-once; dedup by `(series_id, timestamp_ns)` at query and compaction, last write wins |
| Go client | `franz-go` (`kgo`, `kadm` for lag, `kfake` for unit tests) |
| Binaries | `ingestion` module: `cmd/producer`, `cmd/consumer`, `cmd/loadgen`, sharing `internal/adapter/synthetic` |
| Adapters | Synthetic only. DogStatsD, slog, Alpaca, Prometheus deferred |
| Trace context | Producer sets a W3C `traceparent` record header; consumer copies it into gRPC metadata. OTel span links = stretch goal |
| Crash testing | Deterministic test hook (nil in production) aborts between `Append` success and commit for the gate; random kills are the Stage B Chaos Mesh experiment |
| Shutdown timeout | Consumer waits up to `SHUTDOWN_TIMEOUT_SECS` (25 s, below K8s' 30 s grace) for in-flight `Append`, then exits without committing |

## Stage A — Kafka hands-on

Order is chosen for learning: Kafka by hand first, then each side of the pipeline, then failure handling. A1 (Rust) is independent and can be done any time before A6.

### A0. Kafka by hand

- **Learn**: broker, KRaft controller, topic, partition, offset, retention, record key → partition, consumer group, committed offset, lag, rebalance.
- **Explore** (CLI only, inside the Kafka container):
  1. Add a `kafka` service to Compose (`apache/kafka`, single node KRaft). Get it healthy.
  2. Create a throwaway topic with 4 partitions. Produce keyed messages with `kafka-console-producer.sh --property parse.key=true`. Use `kafka-console-consumer.sh --property print.partition=true` to see that the same key always lands on the same partition.
  3. Start one console consumer in group `demo`, then a second one in the same group. Watch partitions get split. Kill one, watch the rebalance.
  4. Stop all consumers, produce 100 messages, run `kafka-consumer-groups.sh --describe --group demo`. That number is lag. Start a consumer and watch it drain.
  5. Use `--reset-offsets` to rewind the group and re-read everything. This is the replay that ADR 0002 has to survive.
- **Build**: a `kafka-init` one-shot Compose service that creates `ingest` and `ingest.dlq` with the settled config.
- **Check yourself**: Why does ordering hold per partition but not per topic? What happens to a group with 20 consumers on a 16-partition topic? What does a committed offset actually point to — the last record read or the next one to read?
- **Done when**: `kafka-topics.sh --describe` shows both topics with the right partitions and retention.
- **Portfolio**: a short "Kafka in 5 commands" note with terminal captures of the rebalance and lag drain.

### A1. Rust: dedup by Point identity

- **Learn**: why at-least-once delivery forces idempotent storage (ADR 0002); last-write-wins merge.
- **Already done**: the memtable overwrites on equal timestamp (`memtable/mod.rs:35-37`), so dedup within one memtable is free.
- **Explore**: find where query merges memtable + chunk results, and where compaction merges chunks. Write down the gap.
- **Build**: query keeps one point per timestamp per series (memtable beats chunks, newer chunk beats older); compaction applies the same rule.
- **Check yourself**: What defines "newer" between two chunks? Could compaction resurrect an older value?
- **Done when**: a server test appending the same batch twice returns one copy; a compaction test with overlapping chunks keeps one copy with the newer value.
- **Portfolio**: a paragraph on why exactly-once is pushed to the storage layer instead of Kafka.

### A2. Producer side: simulator, `cmd/loadgen`, `cmd/producer`

- **Learn**: producer batching (`linger`, batch size), compression, `acks` levels, the idempotent producer (producer id + sequence numbers), partitioners, record headers.
- **Explore**: write a 20-line Go program with `franz-go` that produces a few records with a key and a header; read them back with the console consumer. Then try `acks=0` vs `acks=all` and feel the latency difference.
- **Build**:
  - `internal/adapter/synthetic` modelling N Agents: each has an id, a set of Series (diurnal pattern + noise), a flush interval and a rate profile (`steady`, `spike`, `burst`).
  - A publisher that turns a flush into an `AppendRequest` record keyed by agent id, with `acks=all`, idempotence, lz4, and a W3C `traceparent` header.
  - `cmd/loadgen` as a thin entry point; `cmd/producer` running the synthetic adapter behind a flag.
- **Check yourself**: What exactly does the idempotent producer deduplicate, and what doesn't it cover? What is the difference between franz-go's client-side batching and your Agent's flush?
- **Done when**: `loadgen` runs against Compose and the console consumer shows records spread over all 16 partitions; partition counts look even for 10+ agents.
- **Portfolio**: a diagram of one Ingest batch from simulated agent to partition.

### A3. `cmd/consumer` — the core

- **Learn**: poll loop, manual commit, at-least-once vs at-most-once (commit before or after work), rebalance callbacks (`OnPartitionsRevoked`), franz-go's `BlockRebalanceOnPoll`, poison messages and dead-letter topics.
- **Explore**: write a toy consumer that commits *before* processing and crash it mid-loop — observe lost messages. Then move the commit after processing and observe duplicates instead. This is the whole trade-off in ADR 0002, felt first-hand.
- **Build**: a consumer that, for each record, forwards the `AppendRequest` to `Append` (carrying `traceparent` into gRPC metadata), commits only after success, retries with backoff on failure, and after 5 failed attempts writes the record to `ingest.dlq` with source partition/offset and error, then commits. A revoked partition must never be mid-`Append`.
- **Check yourself**: What happens to the in-flight batch if a rebalance hits mid-`Append` without `BlockRebalanceOnPoll`? Why must a failing record block its partition instead of being skipped? Why is one `Append` per record enough given WAL group commit?
- **Done when** (unit tests with `kfake`, `-race`):
  - no commit until `Append` returns;
  - 5 failures → record in DLQ, offset advanced;
  - 2 failures then success → nothing in DLQ;
  - rebalance during `Append` → commit lands before the partition moves.
- **Portfolio**: a sequence diagram of poll → `Append` → commit, with the crash window marked.

### A4. Shutdown contract

- **Learn**: SIGTERM vs SIGKILL, group leave vs session timeout, why graceful shutdown matters to Kubernetes later.
- **Explore**: kill a console consumer with `kill -TERM` and then `kill -KILL`; compare how fast `kafka-consumer-groups.sh` shows the partitions reassigned.
- **Build**:
  - Consumer on SIGTERM: stop polling → finish in-flight `Append` → commit → leave group → exit, with a bounded timeout (on timeout, exit without committing — safe under ADR 0002).
  - Storage engine on SIGTERM: stop accepting RPCs → flush memtables → `Snapshot` → exit.
  - **Known bug to fix first**: `main.rs:40-43` claims SIGINT/SIGTERM but only awaits `tokio::signal::ctrl_c()` (SIGINT). SIGTERM from `docker compose stop` or Kubernetes kills the process immediately — no RPC drain. No data loss (WAL replays), but slower restart. Also, nothing flushes or snapshots after `serve_with_shutdown` returns, even on SIGINT.
- **Check yourself**: Which timeout in Kafka decides how long a SIGKILLed consumer's partitions stay stuck?
- **Done when**: `docker compose stop consumer` under load leaves no gap and no unexpected duplicates.

### A5. Observability

- **Learn**: what lag measures (end offset − committed offset per partition) and why it is the right scaling signal.
- **Build**: metrics following CLAUDE.md conventions — `ingest_consumer_lag{partition}` (via `kadm`), `ingest_append_duration_seconds{status}`, `ingest_append_retries_total`, `ingest_dlq_batches_total`, published batch/point counters, `worker_state`. A Grafana row for lag, append latency, DLQ.
- **Check yourself**: Does `kafka-consumer-groups.sh` lag match your gauge? If not, why?
- **Done when**: a `spike` run shows lag rising and draining on the dashboard.
- **Portfolio**: the first dashboard screenshot.

### A6. Phase 2 gate

Integration tests (`//go:build integration`, real Kafka + storage engine):

- **Crash mid-batch**: publish N points; run the consumer in-process with its test hook (a function field, nil in production) set to abort after `Append` succeeds but before commit; restart; query over gRPC; exactly N distinct points. Deterministic by design — random process kills are Stage B's Chaos Mesh experiment.
- **Lag drains after burst**: consumer stopped; publish a burst; lag > 0; start consumer; lag reaches 0 within a timeout and all points are queryable.

Plus the A1 Rust tests and A3 unit tests.

- **Portfolio**: Stage A results table — throughput at steady state, peak lag and drain time for a burst, duplicates replayed vs. returned by query.

### A7. Docs sync

Proposed by Claude, applied when you ask: CLAUDE.md Phase 2 checklist/gate, repository structure, Key Design Decisions (point to ADR 0001), remove the write-buffer rules and `BUFFER_*` env vars; README architecture diagram; `ingestion/README.md` with a franz-go option ↔ Kafka config key table (your learning notes).

## Proposed env vars (ingestion)

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:9092` | all |
| `KAFKA_INGEST_TOPIC` | `ingest` | all |
| `KAFKA_DLQ_TOPIC` | `ingest.dlq` | consumer |
| `KAFKA_CONSUMER_GROUP` | `micius-ingest` | consumer |
| `STORAGE_GRPC_ADDR` | `localhost:50051` | consumer |
| `APPEND_MAX_ATTEMPTS` | `5` | consumer |
| `SHUTDOWN_TIMEOUT_SECS` | `25` | consumer |
| `FLUSH_SIZE` | `1000` | producer, loadgen |
| `FLUSH_INTERVAL_MS` | `500` | producer, loadgen |
| `LOADGEN_AGENTS` | `10` | loadgen |
| `LOADGEN_SERIES_PER_AGENT` | `50` | loadgen |
| `LOADGEN_PROFILE` | `steady` | loadgen (`steady` / `spike` / `burst`) |
| `METRICS_ADDR` | `0.0.0.0:2112` | all (one per container) |

## Risks and honest limits

Worth stating in the portfolio write-up rather than hiding:

- **Single broker** — no replication; `acks=all` is configured but proves nothing until Stage B runs 3 brokers.
- **Storage is the ceiling** — single writer until Phase 4; scaling consumers past it only moves lag around.
- **Partition ceiling** — 16 consumers max; adding partitions later remaps agent keys (fine, no ordering requirement).
- **Last write wins on identity** — two different values at the same `(series, ts)` collapse silently. Fine for metrics; revisit for market data ticks.

## Stage B — Kubernetes hands-on (Phase 2.5, sketch)

Requires a CLAUDE.md exception to "Docker Compose only for phases 1–5". Same Learn / Explore / Build shape; detailed when you start it.

| Step | Learn | Build |
|---|---|---|
| B0. Kubernetes by hand | Pod, Deployment, Service, ConfigMap, kubectl, kind/k3d locally | Run the consumer as a Deployment against Kafka in a local cluster |
| B1. Stateful storage | StatefulSet, PVC, headless Service, probe types | Storage engine: 1-replica StatefulSet + PVC; startupProbe gated on WAL replay; `terminationGracePeriodSeconds` sized to A4 |
| B2. Kafka on Kubernetes | Operators, CRDs, Strimzi | Strimzi cluster; optionally 3 brokers to see replication and `acks=all` matter |
| B3. Packaging | Helm templating, values, releases | Helm chart for storage, consumer, producer; loadgen as a Job |
| B4. Autoscaling | HPA vs KEDA, scalers, cooldown | KEDA Kafka scaler on `micius-ingest` lag, 1 → 16 consumers |
| B5. Chaos | Failure injection, blast radius | Chaos Mesh pod kill (consumer, storage) under steady load |
| B6. Cloud weekend | Managed K8s, spot nodes, cost control | Single AZ, spot, teardown script; Grafana event annotations for spike, kill, scale-out |

**Portfolio deliverables**: screenshots, results table (throughput, peak lag, drain time, recovery time after pod kill, duplicates replayed vs. returned), 60–90 s video of spike → scale-out → drain.
