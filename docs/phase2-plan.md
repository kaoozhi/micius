# Phase 2: Go Ingestion Layer — Implementation Plan

## Context

Phase 1 (Rust storage engine) is complete. Phase 2 builds the Go ingestion layer that sits in front of it. The ingestion service receives metrics from external sources, buffers them locally, and flushes them to the Rust gRPC storage engine. The only boundary between Go and Rust is the existing proto contract at `proto/storage/v1/storage.proto`.

**Scope for this implementation**: DogStatsD UDP adapter + Synthetic data adapter. Prometheus scrape, Alpaca WebSocket, and slog TCP adapters are deferred to a later pass. The write path and infrastructure must be solid enough that adding adapters later is mechanical.

The `ingestion/` directory does not yet exist. Everything is greenfield.

---

## gRPC Failure Policy (Datadog Monocle Pattern)

Datadog's forwarder uses a transaction-queue model: each flush batch is a "transaction" that is retried independently with exponential backoff before being dropped as a permanent error. Key properties:

- **3 retry attempts** per batch: 50ms → 100ms → 200ms, each with up to 50% random jitter
- **Total retry budget per batch**: ~400ms worst case — flush goroutine is never stalled longer
- **After max retries**: drop the batch, increment `flush_errors_total{reason="max_retries"}`, log WARN
- **Separate drop counters**: backpressure drops (`dropped_points_total{reason="buffer_full"}`) vs flush drops (`dropped_points_total{reason="max_retries"}`) are always distinct metrics
- The flush goroutine is **never blocked indefinitely** — no `Block until success` mode

---

## Module Structure

Follow the existing `bench/load` pattern — no go.work file, use a `replace` directive:

```
ingestion/go.mod:
  module github.com/kaoozhi/micius/ingestion
  require github.com/kaoozhi/micius/gen v0.0.0
  replace github.com/kaoozhi/micius/gen => ../gen
```

Additional deps needed: `github.com/prometheus/client_golang`, `go.opentelemetry.io/otel` (W3C trace propagation).

---

## File Plan

### `internal/model/datapoint.go`
Single exported struct mirroring the proto `DataPoint`:
```go
type DataPoint struct {
    MetricName  string
    Tags        map[string]string
    TimestampNs int64
    Value       float64
}
```
No methods. Pure data carrier.

---

### `internal/storage/client.go`
Thin wrapper around the generated gRPC client.

**Interface exposed to write buffer**:
```go
type StorageClient interface {
    Append(ctx context.Context, points []model.DataPoint) (uint64, error)
    Close() error
}
```

**Key implementation details**:
- `NewClient(addr string, opts ...grpc.DialOption) (*Client, error)` — dials with `grpc.WithBlock()` absent (non-blocking connect)
- Converts `[]model.DataPoint` → `[]*storagev1.DataPoint` on each call
- Propagates W3C TraceContext via `go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc` unary interceptor (required by CLAUDE.md: "All gRPC calls must propagate W3C TraceContext headers")
- Instruments: `grpc_requests_total{method, status}`, `grpc_duration_seconds{method}` histograms

---

### `internal/buffer/write_buffer.go`
The core backpressure and batching layer.

**Config** (from env vars, all with defaults):
```go
type Config struct {
    Capacity        int           // BUFFER_CAPACITY, default 100_000
    FlushSize       int           // BUFFER_FLUSH_SIZE, default 1000
    FlushInterval   time.Duration // BUFFER_FLUSH_INTERVAL_MS, default 500ms
    MaxRetries      int           // hardcoded 3
    RetryBaseDelay  time.Duration // hardcoded 50ms
}
```

**Write path** — non-blocking, called by adapters:
```go
func (b *WriteBuffer) Write(dp model.DataPoint) error {
    select {
    case b.ch <- dp:
        return nil
    default:
        b.droppedTotal.WithLabelValues("buffer_full").Inc()
        return ErrBufferFull
    }
}
```

**Flush loop** — single goroutine, `Run(ctx context.Context) error`:
1. Wait for `FlushInterval` tick OR `len(b.ch) >= FlushSize`
2. Drain up to `FlushSize` points into a local slice (non-blocking drain with `for { select { case dp := <-b.ch: ... default: break } }`)
3. If slice is empty, continue
4. Call `flushWithRetry(ctx, batch)` — retries 3× with backoff+jitter
5. On permanent failure: `droppedTotal.WithLabelValues("max_retries").Add(len(batch))`
6. Update `workerState` gauge: 0=idle, 1=flushing, 2=error (per CLAUDE.md worker observability)

**Metrics**:
- `write_buffer_depth` gauge — `len(b.ch)` sampled each flush cycle
- `write_buffer_dropped_total{reason}` counter — "buffer_full" + "max_retries"
- `flush_duration_seconds` histogram
- `flush_batch_size` histogram
- `worker_state{worker="write_buffer"}` gauge

---

### `internal/adapter/dogstatsd.go`
UDP listener on `DOGSTATSD_PORT` (default 8125).

**Line protocol**:
```
metric.name:value|type[|@sample_rate][|#tag1:val1,tag2:val2]
```

**Supported types**: `g` (gauge), `c` (counter), `ms` (timer) — all stored as raw float64 values. Type is stored as a tag `statsd_type=g/c/ms` so the query layer can distinguish if needed.

**Key functions**:
- `ParseLine(line string) (model.DataPoint, error)` — exported for unit testing
  - Parses metric name (before `:`)
  - Parses value (between `:` and `|`)
  - Parses type (after first `|`)
  - Parses tags (after `#` prefix), splits on `,`, then `:` for key/val
  - Returns `ErrInvalidLine` for malformed input
- `Run(ctx context.Context) error` — opens UDP conn, reads packets in loop, calls `ParseLine`, calls `buf.Write`; on `ErrBufferFull` increments adapter drop counter but continues

**Metrics**:
- `dogstatsd_packets_received_total` counter
- `dogstatsd_parse_errors_total` counter
- `dogstatsd_dropped_total` counter (backpressure from buffer)

---

### `internal/adapter/synthetic.go`
Generates synthetic time series at configurable intervals. Used for smoke testing the full pipeline without external dependencies.

**Config per metric** (via `SyntheticConfig` struct, populated from a hardcoded default set or env vars):
```go
type MetricSpec struct {
    Name       string
    Tags       map[string]string
    Amplitude  float64   // peak-to-peak swing
    Noise      float64   // fraction of amplitude added as Gaussian noise
    PeriodSec  float64   // default 86400 (24h diurnal)
    IntervalMs int       // emit interval, default 1000ms
}
```

**Value generation**: `v = amplitude * sin(2π * t / period) + noise * amplitude * randn()`

**Run(ctx context.Context) error**: spawns one goroutine per MetricSpec, each ticking at `IntervalMs`, calling `buf.Write`.

**Metrics**:
- `synthetic_points_emitted_total{metric}` counter

---

### `cmd/ingestion/main.go`
Wires everything together:
1. Load config from env
2. Connect to storage engine gRPC (log fatal if addr is set and connection refuses after 5s)
3. Create `WriteBuffer`
4. Create enabled adapters (DogStatsD + Synthetic by default; Synthetic disabled if `SYNTHETIC_ENABLED=false`)
5. Start Prometheus metrics HTTP server on `METRICS_PORT` (default 9092)
6. Run all components as goroutines under a shared `context.Context`
7. `signal.NotifyContext` for SIGTERM/SIGINT → cancel context → wait for goroutines with 10s timeout

---

## Tests

### `internal/buffer/write_buffer_test.go`
- `TestBackpressure`: fill buffer to `Capacity`, assert `Write` returns `ErrBufferFull`, assert drop counter incremented
- `TestFlushOnSize`: write `FlushSize` items, verify flush fires before interval elapses
- `TestFlushOnInterval`: write 1 item, verify flush fires within `FlushInterval + 50ms`
- `TestRetryAndDrop`: inject a `StorageClient` stub that always fails; after 3 failures assert batch is dropped and `max_retries` counter incremented; assert goroutine unblocked within 2s

### `internal/adapter/dogstatsd_test.go`
- `TestDogStatsDParse`: table-driven, covers gauge/counter/timer, with and without tags, with sample rate, multi-tag, tag with no value → error
- `TestDogStatsDParse_Invalid`: missing `:`, missing `|`, empty metric name → `ErrInvalidLine`

### `internal/adapter/synthetic_test.go`
- `TestSyntheticEmits`: start adapter, read from a stub buffer, assert ≥N points emitted within deadline

### `internal/adapter/integration_test.go` (`//go:build integration`)
- `TestEndToEnd`: spins up a real gRPC server (implemented in Go as a test stub implementing `StorageServiceServer`, no Docker needed for unit-level integration) or connects to `STORAGE_GRPC_ADDR` if set
  - Sends 50 DogStatsD UDP packets → verify buffer flushes → verify stub received them all
  - Starts Synthetic adapter for 2s → verify ≥2 batches received by stub

---

## Environment Variables (additions to CLAUDE.md table)

| Variable | Default | Description |
|----------|---------|-------------|
| `METRICS_PORT` | `9092` | Prometheus /metrics listen port for ingestion service |
| `SYNTHETIC_ENABLED` | `true` | Enable synthetic data generator |
| `SYNTHETIC_INTERVAL_MS` | `1000` | Emit interval for each synthetic metric |

---

## Load Test Progression

Understanding the concurrency model is critical for designing meaningful load tests. The storage engine faces write concurrency only when multiple callers invoke `Append()` simultaneously. With a single ingestion instance and one flush goroutine, the engine sees one sequential writer — so the two load test concerns must be kept separate.

### Concurrency model at each layer

```
[100 UDP senders]
      │ UDP packets
      ▼
DogStatsD adapter (1 read goroutine)
      │ Write() non-blocking
      ▼
Write buffer (1 flush goroutine)        ← single sequential writer
      │ gRPC Append()
      ▼
Rust storage engine
      │
      ├── Concurrent writers only from multiple ingestion instances
      └── Read/write concurrency from simultaneous Query() calls
```

### Phase 2 — two independent tests, two different concerns

**Test 1: ingestion pipeline throughput** (`bench/load -mode=dogstatsd`)

Added to `bench/load/` as a new `dogstatsd.go` file (same module, new mode flag). Spawns N goroutines each firing DogStatsD UDP packets at max rate to port 8125. The storage engine is incidental here.

Measures:
- UDP parse throughput (packets/sec through `ParseLine`)
- Write buffer saturation rate (`ErrBufferFull` / `dogstatsd_dropped_total`)
- Flush goroutine drain rate (batch size distribution, flush latency)
- Storage engine sequential batch append throughput (1 writer, large batches)

```bash
# run against a live ingestion service + storage engine
go run ./bench/load -mode=dogstatsd -workers=100 -addr=localhost:8125 -duration=60s
```

**Test 2: storage engine concurrent write throughput** (`bench/load -workers=100`, existing)

Already implemented. 100 goroutines call `Append()` directly over gRPC, bypassing the ingestion layer entirely. This is what exercises WAL group commit, shard parallelism, and memtable lock contention.

```bash
go run ./bench/load -workers=100 -addr=localhost:50051 -duration=60s
```

### Phase 4+ — horizontal scale (deferred)

The realistic production scenario: N ingestion service instances, each receiving from their own set of clients, all flushing concurrently to the same storage engine. This is when the storage engine's WAL design earns its full value.

```
[Cluster A clients] → ingestion-instance-A ──┐
[Cluster B clients] → ingestion-instance-B ──┼──► gRPC Append() concurrent
[Cluster C clients] → ingestion-instance-C ──┘         │
                                                 Rust storage engine
                                                 WAL group commit batches
                                                 all N callers into 1 fsync
```

Implementation: `docker compose scale ingestion=N`, each instance bound to a different UDP port range or fronted by a load balancer. A modified bench/load targets each instance independently.

This test is out of scope for Phase 2 — it requires the full docker-compose environment and is more meaningful once the query layer (Phase 3) is in place to verify data integrity under concurrent writes.

---

## Verification

Phase 2 gate tests:
```bash
cd ingestion
go test ./internal/buffer/... -run TestBackpressure -race
go test ./internal/adapter/... -run TestDogStatsDParse -race
go test ./... -tags integration -run TestEndToEnd -race
```

Smoke test with real storage engine:
```bash
make up  # start storage engine via docker-compose
DOGSTATSD_PORT=8125 STORAGE_GRPC_ADDR=localhost:50051 go run ./cmd/ingestion
echo "test.metric:42|g|#host:local" | nc -u -w1 localhost 8125
# check logs for "flushed batch" and metrics at localhost:9092/metrics
```

Load test (Phase 2):
```bash
make up
go run ./bench/load -mode=dogstatsd -workers=100 -addr=localhost:8125 -duration=60s
# watch: localhost:9092/metrics — write_buffer_dropped_total, flush_duration_seconds
# compare: go run ./bench/load -workers=100 -addr=localhost:50051 -duration=60s (direct)
```
