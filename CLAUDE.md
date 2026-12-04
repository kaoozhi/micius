# Micius — CLAUDE.md

## Project

A time-series storage engine built from scratch in Rust and Go, with
LSM-inspired columnar chunk storage, DogStatsD and financial market data
ingestion, tag-based querying, and exactly-once alerting webhooks.

> Stack: **Rust** (storage engine) · **Go** (ingestion, query, alerts) · **TypeScript** (LLM gateway, phases 6+)  
> Current scope: Phases 1–3

---

## Working Style

This project is built and tested by the developer manually.

### Claude's role in this project
- **Review and advise** — critique code I write, suggest improvements, catch bugs
- **Explain** — explain concepts, tradeoffs, and design decisions when asked
- **Targeted help** — write specific functions or components when explicitly asked
- **README sync** — after any code change that affects architecture, env vars, startup behaviour, background tasks, or design decisions: identify which README sections are stale, propose the minimal accurate diff, and apply it only when asked
- **Do not** autonomously generate entire files or modules unprompted
- **Do not** run tests — I run all tests myself
- **Do not** run build commands — I build manually
- **Do not** execute docker compose commands — I manage the environment

### What to expect from me
- I will write the code and run the tests
- I will paste errors or test output when I need help debugging
- I will ask specific questions rather than requesting full implementations
- When I ask "what do you think of this?", review and critique with concise response — do not rewrite

### When I ask for code
- Write the specific function or struct I ask for — nothing more
- Do not generate surrounding boilerplate unless I ask
- Do not add imports I didn't ask for
- Prefer showing me the pattern once so I can apply it myself

---

## Commands

### Proto (run after any change to .proto files)
```bash
make proto
```

### Build
```bash
make build                              # build all services

cd storage-engine && cargo build --release
cd ingestion && go build ./...
cd query && go build ./...
```

### Test
```bash
make test                               # run all tests

cd storage-engine && cargo test
cd ingestion && go test ./... -race
cd query && go test ./... -race

# Integration tests require Docker (tagged with //go:build integration)
cd ingestion && go test ./... -race -tags integration
cd query && go test ./... -race -tags integration
```

### Lint
```bash
cd storage-engine && cargo clippy -- -D warnings
cd ingestion && golangci-lint run
cd query && golangci-lint run
```

### Run locally
```bash
make up       # docker compose up --build -d
make down     # docker compose down
make logs     # docker compose logs -f
```

### Chaos
```bash
make chaos    # runs Toxiproxy fault injection scenarios
```

---

## Repository Structure

```
micius/
├── CLAUDE.md
├── Makefile
├── docker-compose.yml
├── proto/
│   └── storage/
│       └── v1/
│           └── storage.proto          # gRPC contract — Go client, Rust server
├── gen/                               # generated protobuf code — never edit directly
│   └── storage/
│       └── v1/
├── storage-engine/                    # Rust — WAL, chunk store, gRPC server
│   ├── src/
│   │   ├── main.rs
│   │   ├── lib.rs                     # library root — re-exports modules
│   │   ├── config.rs                  # StorageConfig from env vars
│   │   ├── types.rs                   # DataPoint, SeriesKey, SeriesId, ChunkId
│   │   ├── wal/
│   │   │   ├── mod.rs
│   │   │   ├── writer.rs              # append + fsync + segment rotation
│   │   │   ├── group_commit.rs        # WalSender — channel-based batching, one fsync per batch, DrainBefore for per-shard GC
│   │   │   ├── proto.rs               # WalEntry, WalDataPoint prost structs
│   │   │   └── recovery.rs            # CRC32 replay on startup, torn-write detection
│   │   ├── memtable/
│   │   │   └── mod.rs                 # 16-shard BTreeMap, shard_index (xxh64 bitmask), series_id_from_parts
│   │   ├── chunk/
│   │   │   ├── mod.rs
│   │   │   ├── writer.rs              # columnar layout, delta encoding, lz4
│   │   │   ├── reader.rs              # decompress + decode
│   │   │   └── format.rs              # binary format constants and helpers
│   │   ├── index/
│   │   │   ├── chunk_index.rs         # time-range + stats pruning +inverted index for multi-tag intersection
│   │   │   ├── mod.rs
│   │   │   └── persistence.rs         # Index Persistence and Startup Recovery
│   │   ├── compaction/
│   │   │   └── mod.rs                 # size-tiered background worker
│   │   ├── metrics.rs                 # Prometheus metrics (OnceLock pattern, axum /metrics)
│   │   └── server/
│   │       └── mod.rs                 # tonic gRPC server — Append, Query, Compact, Snapshot
│   ├── tests/
│   │   ├── chunkreader.rs             # chunk reader tests
│   │   ├── chunkwriter.rs             # chunk writer tests
│   │   ├── compaction.rs              # compaction tests
│   │   ├── index.rs                   # chunk index + tag index tests
│   │   ├── memtable.rs                # memtable tests
│   │   ├── server.rs                  # gRPC server integration tests
│   │   ├── wal.rs                     # WAL + group commit integration tests
│   │   └── common/
│   │       └── mod.rs                 # shared test helpers
│   ├── build.rs                       # prost-build code generation
│   └── Cargo.toml
├── ingestion/                         # Go — adapters, write buffer, gRPC client
│   ├── cmd/ingestion/main.go
│   ├── internal/
│   │   ├── model/datapoint.go         # shared DataPoint struct
│   │   ├── buffer/write_buffer.go     # bounded channel + backpressure
│   │   ├── adapter/
│   │   │   ├── dogstatsd.go           # UDP listener, statsd line protocol
│   │   │   ├── alpaca.go              # WebSocket client, auto-reconnect
│   │   │   ├── prometheus.go          # scrape client, per-target intervals
│   │   │   ├── synthetic.go           # diurnal cycles, configurable noise
│   │   │   └── slog.go                # TCP listener, JSON log extraction
│   │   └── storage/client.go          # gRPC client → Rust storage engine
│   └── go.mod
├── query/                             # Go — query API, aggregation, alert worker
│   ├── cmd/query/main.go
│   ├── internal/
│   │   ├── api/types.go               # QueryRequest, QueryResponse
│   │   ├── parser/query_parser.go     # time range + tag filter parsing
│   │   ├── router/chunk_router.go     # query execution pipeline
│   │   ├── aggregation/engine.go      # mean, sum, min, max, p50, p95, p99
│   │   └── alert/
│   │       ├── worker.go              # rule evaluation, outbox enqueue
│   │       └── webhook.go             # delivery worker, retry, dead-letter
│   ├── migrations/                    # Postgres schema migrations
│   └── go.mod
└── monitoring/
    ├── prometheus.yml
    └── grafana/dashboards/
```

---

## Architecture

### Language ownership — strict boundaries

| Component | Language | Reason |
|-----------|----------|--------|
| WAL, chunk store, compaction | Rust | GC-pause-free I/O, fsync latency predictability |
| gRPC storage server | Rust (tonic) | Owns the data, exposes it |
| Ingestion adapters, write buffer | Go | Goroutine concurrency for multiple adapters |
| Query API, aggregation | Go | HTTP serving, concurrent range queries |
| Alert worker, webhook delivery | Go | Scheduling, Postgres coordination |
| LLM gateway (phase 6+) | TypeScript | Anthropic/OpenAI SDK ecosystem |

**Rule**: never add a database dependency to the Rust storage engine. It writes directly to the local filesystem. Postgres is for Go-level coordination only (outbox, job log).

### Data flow

```
[DogStatsD UDP]     ─┐
[Alpaca WebSocket]  ─┤─► [Write Buffer] ─► gRPC Append ─► [WAL] ─► [Memtable]
[Prometheus Scrape] ─┤                                               │
[Synthetic]         ─┤                                               │ flush
[slog TCP]          ─┘                                               ▼
                                                              [Chunk Files]
                                                              (local disk)
                                                                     │
                                                         ┌───────────┘
                                                         ▼
                                              [Chunk Index + Tag Index]
                                                         │
                                              [Query API — Go]
                                                         │
                                              [Alert Worker — Go]
                                                         │
                                              [Webhook Outbox — Postgres]
```

### gRPC contract

The only boundary between Go and Rust is `proto/storage/v1/storage.proto`.

- Go services are **clients only** — never implement the storage gRPC server in Go
- Rust is the **server only** — never call external services from the Rust storage engine
- After any `.proto` change: run `make proto` before building either side

---

## Current State

### Phase completion

- [~] **Phase 1** — Rust storage engine
- [ ] **Phase 2** — Go ingestion layer
- [ ] **Phase 3** — Go query and alert layer

### Phase 1 progress
- [x] WAL writer (append + fsync + segment rotation)
- [x] WAL recovery (replay on startup, torn-write detection)
- [x] WAL group commit (WalSender — channel batching, one fsync per N concurrent writers)
- [x] WAL sharding (16 shards, shard-{i}/ dirs, parallel fsyncs, per-shard recovery and GC)
- [x] Memtable (BTreeMap, flush threshold)
- [x] Memtable sharding (16 shards, xxh64 bitmask routing, periodic sweep, WAL watermarks)
- [x] Chunk writer (columnar layout, delta encoding, lz4, bloom filter)
- [x] Chunk reader (decompress + decode)
- [x] Chunk index (time-range pruning, stats-based predicate pushdown) + Tag inverted index (multi-tag intersection)
- [x] Chunk index persistence (load index snapshot on restart, scan chunk not in snapshot, replay WAL)
- [x] Compaction worker (size-tiered, background Tokio task)
- [x] tonic gRPC server (Append, Query streaming, Compact, Snapshot)
- [x] Prometheus metrics server (OnceLock counters + axum /metrics endpoint)
- [x] Docker + CI (multi-stage Dockerfile, docker-compose, GitHub Actions, grpcurl smoke test)
- [~] All Phase 1 tests passing (in progress)

### Phase 2 progress
- [ ] Write buffer (bounded channel, backpressure, batch flush)
- [ ] DogStatsD UDP adapter
- [ ] Alpaca WebSocket adapter
- [ ] Prometheus scrape adapter
- [ ] Synthetic generator
- [ ] slog TCP adapter
- [ ] gRPC storage client
- [ ] All Phase 2 tests passing

### Phase 3 progress
- [ ] Query HTTP API (POST /query, GET /schema)
- [ ] Time range parser (ISO8601 + relative: 1h, 24h, 7d)
- [ ] Aggregation engine (mean, sum, min, max, p50, p95, p99)
- [ ] Bucketed aggregation (windowed by resolution)
- [ ] Alert evaluation worker
- [ ] Webhook outbox (Postgres transactional outbox)
- [ ] Webhook delivery worker (exponential backoff, dead-letter)
- [ ] Idempotency key deduplication
- [ ] All Phase 3 tests passing

### Known gaps / open questions
- Compaction strategy: size-tiered chosen — leveled TBD for later phase
- Bloom filter false positive rate: not yet tuned (default 1%)
- WAL + memtable sharding ceiling (~3,400 req/s on APFS) is hardware-bound — Linux NVMe with truly independent devices per shard would approach linear scaling
- slog adapter field extractor config format: not yet finalized

---

## Conventions

### Error handling

**Rust**
```rust
// Application code: use anyhow
use anyhow::{Context, Result};
fn open_wal(path: &Path) -> Result<WalWriter> {
    File::open(path).context("failed to open WAL file")?;
}

// Library/trait boundaries: use thiserror
#[derive(thiserror::Error, Debug)]
pub enum StorageError {
    #[error("WAL checksum mismatch at offset {offset}")]
    ChecksumMismatch { offset: usize },
}

// Never use unwrap() in non-test code — use ? or explicit match
// Never use panic! in production paths
```

**Go**
```go
// Always wrap with context
if err != nil {
    return fmt.Errorf("flush memtable: %w", err)
}
// Never discard errors with _
// Never use log.Fatal outside of main()
```

### Protobuf

- Only add fields — never remove or renumber existing fields
- Use `sint64` for timestamps (handles negative values efficiently)
- Use `map<string, string>` for tags — never encode tags as repeated key-value pairs
- Run `make proto` after any change before building

### Testing

**Go**
```go
// Unit tests: no build tag
func TestWriteBuffer_Backpressure(t *testing.T) { ... }

// Integration tests: require Docker, use build tag
//go:build integration
func TestIngestion_EndToEnd(t *testing.T) { ... }

// Always use -race flag — data race detection is mandatory
```

**Rust**
```rust
// Unit tests in same file as implementation
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;    // always use tempdir for WAL/chunk tests
}

// Integration tests in tests/ directory
// Always use real filesystem — no mocking of disk I/O
```

### Observability

Every new component must instrument:
```go
// Go — every HTTP handler
requestDuration.WithLabelValues(method, path, status).Observe(duration.Seconds())

// Go — every background worker
workerState.WithLabelValues(workerName).Set(stateValue)  // 0=idle, 1=running, 2=error
```

```rust
// Rust — every gRPC method
grpc_request_duration_seconds
    .with_label_values(&[method_name, status_code])
    .observe(elapsed.as_secs_f64());
```

All gRPC calls must propagate W3C TraceContext headers — never initiate a gRPC call without extracting and forwarding the trace context from the incoming request.

### Logging

**Go**: use `log/slog` with JSON handler in production, text handler in development.
```go
slog.Info("memtable flushed",
    "series_count", seriesCount,
    "entry_count", entryCount,
    "duration_ms", elapsed.Milliseconds(),
)
```

**Rust**: use `tracing` crate with `tracing-subscriber`.
```rust
tracing::info!(
    series_count = series_count,
    entry_count = entry_count,
    duration_ms = elapsed.as_millis(),
    "memtable flushed"
);
```

---

## Do Not

### Storage engine (Rust)
- **Do not** use `unwrap()` or `expect()` outside of tests
- **Do not** add any database client dependency — the engine writes to local filesystem only
- **Do not** change the chunk file magic bytes (`0x4D494349`) — breaks existing chunk files
- **Do not** implement the gRPC client in Rust — Go services are always the gRPC clients
- **Do not** store series metadata in the chunk files themselves — that belongs in the chunk index

### Ingestion (Go)
- **Do not** call the query API from the ingestion service — ingestion is write-only
- **Do not** block on write buffer full — return `ErrBufferFull` immediately (backpressure)
- **Do not** parse DogStatsD tags as ordered — tag maps are always unordered

### Query and alerts (Go)
- **Do not** use an ORM — use `pgx` directly for all Postgres queries
- **Do not** store time-series data in Postgres — only coordination state (outbox, job log)
- **Do not** delete from `webhook_deliveries` — mark as `delivered` or `dead_letter` only
- **Do not** retry a webhook after `max_retries` — move to dead_letter, do not keep retrying
- **Do not** use `time.Now()` directly in alert idempotency keys — truncate to window bucket first

### General
- **Do not** edit files in `gen/` — always regenerate with `make proto`
- **Do not** add Kubernetes manifests — Docker Compose only for phases 1–5
- **Do not** commit `.env` files — use `.env.example` with placeholder values
- **Do not** hardcode service addresses — always use environment variables

---

## Environment Variables

### storage-engine
| Variable | Default | Description |
|----------|---------|-------------|
| `MICIUS_WAL_DIR` | `/var/micius/data/wal` | WAL segment directory |
| `MICIUS_WAL_MAX_SEGMENT_MB` | `4` | Rotate WAL segment after this many MB |
| `MICIUS_WAL_CHANNEL_CAPACITY` | `2048` | Group commit channel buffer depth |
| `MICIUS_WAL_MAX_BATCH` | `512` | Max requests batched per fsync |
| `MICIUS_WAL_BATCH_DELAY_US` | `0` | Collect window before flushing batch (µs); tune to fsync latency on fast storage |
| `MICIUS_CHUNK_DIR` | `/var/micius/data/chunks` | Chunk file directory |
| `MICIUS_INDEX_PATH` | `/var/micius/data/index.bin` | Bincode snapshot path |
| `MICIUS_MEMTABLE_FLUSH_MB` | `32` | Total memtable flush threshold (split evenly across shards) |
| `MICIUS_MEMTABLE_SHARDS` | `16` | Number of memtable shards — must be a power of 2 |
| `MICIUS_COMPACTION_INTERVAL_SECS` | `300` | Compaction worker interval |
| `MICIUS_COMPACTION_MIN_THRESHOLD` | `4` | Min chunk count before compaction runs |
| `MICIUS_COMPACTION_SIZE_RATIO` | `1.5` | Size ratio for grouping candidate chunks |
| `MICIUS_GRPC_ADDR` | `0.0.0.0:50051` | gRPC server listen address |
| `MICIUS_METRICS_ADDR` | `0.0.0.0:9091` | Prometheus /metrics listen address |

### ingestion
| Variable | Default | Description |
|----------|---------|-------------|
| `STORAGE_GRPC_ADDR` | `localhost:50051` | Rust storage engine address |
| `DOGSTATSD_PORT` | `8125` | UDP listener port |
| `SLOG_TCP_PORT` | `9998` | slog TCP listener port |
| `ALPACA_API_KEY` | — | Required for Alpaca adapter |
| `ALPACA_API_SECRET` | — | Required for Alpaca adapter |
| `BUFFER_CAPACITY` | `100000` | Write buffer max items |
| `BUFFER_FLUSH_SIZE` | `1000` | Flush when batch reaches this size |
| `BUFFER_FLUSH_INTERVAL_MS` | `500` | Flush interval regardless of batch size |

### query
| Variable | Default | Description |
|----------|---------|-------------|
| `STORAGE_GRPC_ADDR` | `localhost:50051` | Rust storage engine address |
| `DATABASE_URL` | — | Postgres connection string |
| `HTTP_PORT` | `8081` | Query API port |
| `ALERT_EVAL_INTERVAL_SECS` | `30` | Alert evaluation frequency |
| `WEBHOOK_MAX_RETRIES` | `5` | Max delivery attempts before dead-letter |

---

## Key Design Decisions

These decisions are settled. Do not revisit without strong justification.

**WAL group commit**: concurrent Append RPCs enqueue frames on an `mpsc` channel and await a `oneshot` reply. A single `wal_task` drains the backlog with `try_recv()`, writes all frames in one `write_all`, calls `sync_all()` once, then replies to all waiters. Batch size emerges from fsync latency × arrival rate — no artificial delay. Benchmark: 5.9× throughput at 100 workers vs the Mutex design (23k → 141k pts/s on macOS Intel).

**WAL sharding (16 shards)**: each shard writes to `wal_dir/shard-{i}/` — an independent WalWriter and wal_task per shard. The append handler routes points to their shard, spawns one Tokio task per shard for parallel WAL appends, then joins all handles before memtable inserts. Total WAL wait = max(shard latencies) not sum. Per-shard recovery on startup (each shard replays its own directory independently). WAL GC is per-shard: after flush, `wals[i].drain_completed_before(seq)` runs immediately without waiting for other shards. Benchmark: +31% throughput on APFS (260k → 341k pts/s at 300 workers) — parallel fsync across independent subdirectories provides partial APFS-level parallelism.

**Memtable sharding (16 shards)**: each write is routed to `shard = hash(series_key) & (N-1)` — xxh64 over `"metric_name,k1=v1,k2=v2"` (BTreeMap-sorted tags), bitmask instead of modulo (N must be a power of 2). Each shard has its own `Mutex<Memtable>` so concurrent writers on different series never contend. Flush is decoupled from the RPC handler: a 200ms periodic sweep scans shards sequentially, drains any exceeding their per-shard threshold, and advances a per-shard watermark. Benchmark: 10.9× throughput vs the original Mutex baseline (23k → 260k pts/s).

**WAL entry format**: length-prefix + CRC32 checksum + protobuf payload. Length prefix enables forward scanning during recovery. CRC32 detects torn writes — recovery stops at first checksum mismatch, does not attempt to skip and continue.

**Chunk file format**: columnar layout with timestamps and values in separate columns. Delta-encode timestamps before lz4 compression — consecutive timestamps compress from ~8 bytes to ~1–2 bytes per entry. Bloom filter in footer for series existence check before decompression.

**Compaction strategy**: size-tiered compaction. Simpler than leveled, better write throughput, acceptable read amplification for this workload. Trade space amplification during compaction for write efficiency.

**Tag inverted index**: `HashMap<(tag_key, tag_value), HashSet<SeriesId>>`. Multi-tag queries are set intersections — no full scan. Trade memory for query speed. Index lives in memory, rebuilt from chunk metadata on restart.

**Webhook idempotency**: idempotency key is `SHA256(rule_id + time_window_bucket)`. `ON CONFLICT DO NOTHING` in Postgres prevents duplicate enqueue. Delivery worker reads outbox — never enqueues. These are strictly separated concerns.

**Write buffer backpressure**: non-blocking write — return `ErrBufferFull` immediately rather than blocking the adapter goroutine. Adapters increment a `dropped_points_total` counter on backpressure. Callers decide how to handle it — DogStatsD drops silently, Alpaca pauses consumption.

---

## Phase Gate Criteria

Do not start the next phase until the current gate passes.

### Phase 1 gate
All of the following tests must pass:
```
cargo nextest run --test wal test_append_and_recover
cargo nextest run --test wal test_torn_write_stops_recovery
cargo nextest run --test chunkwriter test_bloom_filter_in_footer
cargo nextest run --test chunkreader test_read_single_series_roundtrip
cargo nextest run --test index test_multi_tag_intersection
cargo nextest run --test index test_time_range_pruning
cargo nextest run --test index test_stats_predicate_gt
cargo nextest run --test compaction tests::compacted_chunks_queryable
cargo nextest run --test wal test_group_commit_concurrent_appends_unique_sequences
cargo nextest run --test wal test_group_commit_data_is_recoverable
cargo nextest run --test server test_data_queryable_after_flush
```

Or run all gate tests in one shot:
```
cargo nextest run
```

### Phase 2 gate
All of the following tests must pass:
```
go test ./internal/buffer/... -run TestBackpressure
go test ./internal/adapter/... -run TestDogStatsDParse
go test ./... -tags integration -run TestEndToEnd
```
End-to-end test must confirm: data written via each of the four adapters is queryable from the storage engine.

### Phase 3 gate
End-to-end scenario must pass without manual intervention:
1. URL shortener emits a log line with `latency_ms > threshold`
2. slog adapter extracts and ingests the metric
3. Alert worker detects the threshold breach within two evaluation cycles
4. Webhook delivery worker delivers exactly one webhook to the test receiver
5. Resubmitting the same alert does not produce a duplicate delivery (idempotency check)

---

## Agent skills

### Issue tracker

Issues live as local markdown under `.scratch/<feature>/`. See `docs/agents/issue-tracker.md`.

### Domain docs

Single-context: one `GLOSSARY.md` + `docs/adr/` at the repo root. See `docs/agents/domain.md`.
