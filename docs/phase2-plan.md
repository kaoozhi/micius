# Phase 2: Go Ingestion Layer — Implementation Plan

## Context

Phase 1 (Rust storage engine) is complete. Phase 2 builds the Go ingestion layer in front of it. The ingestion service receives metrics from external sources, buffers them in memory, batches them, and flushes them to the Rust gRPC storage engine. The only boundary between Go and Rust is the existing proto contract at `proto/storage/v1/storage.proto`.

**Scope for this implementation**: DogStatsD UDP adapter + Synthetic data adapter. Prometheus scrape, Alpaca WebSocket, and slog TCP adapters are deferred to a later pass. The write path and infrastructure must be solid enough that adding adapters later is mechanical.

The `ingestion/` directory does not yet exist. Everything is greenfield.

---

## Delivery Guarantee

Phase 2 ingestion is **at-most-once** for metrics.

Each accepted point is held in an in-memory bounded buffer until it is flushed to storage. A batch is retried for a bounded time on transient gRPC failures, then dropped. This matches metric-forwarder semantics: the service must remain available under downstream failure, and every loss path must be visible through metrics.

Guarantees:

- `Write()` never blocks on a full buffer.
- Flush retries are bounded by config.
- Failed batches are eventually dropped, not retried forever.
- Drops from buffer backpressure and drops from failed flushes are counted separately.
- No idempotency is inferred from `AppendResponse.sequence`; the proto marks it as an opaque ordering token, not a deduplication key.

Non-goals for Phase 2:

- Durable local spool.
- Exactly-once ingestion.
- Cross-restart replay of buffered points.

---

## gRPC Failure Policy

Each flush batch is treated as an independent transaction.

Defaults:

- `BUFFER_FLUSH_MAX_RETRIES=3`
- `BUFFER_FLUSH_RETRY_BASE_DELAY_MS=50`
- Backoff schedule: 50ms -> 100ms -> 200ms, plus up to 50% jitter
- `STORAGE_APPEND_TIMEOUT_MS=1000` per append attempt
- `BUFFER_FLUSH_RETRY_BUDGET_MS=750` total wall-clock per batch — whichever of `MAX_RETRIES` or this budget trips first ends the batch (see the flush-worker head-of-line note below)

Retry only transient statuses:

- `Unavailable`
- `DeadlineExceeded`
- `ResourceExhausted`
- transport-level connection errors that map to a transient gRPC failure

Do not retry non-transient statuses such as `InvalidArgument`, `PermissionDenied`, or malformed request errors. Drop the batch immediately, increment the failure/drop counters, and log at WARN.

Metrics:

- `write_buffer_dropped_total{reason="buffer_full"}` — point dropped before entering the buffer
- `write_buffer_dropped_total{reason="max_retries"}` — point dropped after retry-count exhaustion
- `write_buffer_dropped_total{reason="retry_budget"}` — point dropped after the per-batch wall-clock retry budget expired
- `write_buffer_dropped_total{reason="non_retryable"}` — point dropped after non-retryable gRPC error
- `write_buffer_flush_failures_total{reason,status}` — failed flush attempts or batches
- `write_buffer_flush_retries_total{status}` — retry attempts

The flush worker must never block indefinitely.

---

## Module Structure

Follow the existing `bench/load` pattern — no `go.work` file, use a `replace` directive:

```go
module github.com/kaoozhi/micius/ingestion

require github.com/kaoozhi/micius/gen v0.0.0

replace github.com/kaoozhi/micius/gen => ../gen
```

Required dependencies:

- `github.com/prometheus/client_golang`
- `go.opentelemetry.io/otel`
- `go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc`
- `google.golang.org/grpc`
- `gopkg.in/yaml.v3` (synthetic scenario files)

---

## File Plan

### `internal/model/datapoint.go`

Single exported struct mirroring proto `DataPoint`:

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

Interface exposed to the write buffer:

```go
type StorageClient interface {
    Append(ctx context.Context, points []model.DataPoint) (uint64, error)
    Close() error
}
```

Implementation details:

- `NewClient(addr string, opts ...grpc.DialOption) (*Client, error)`
- Use `grpc.NewClient` with insecure transport by default for local development.
- Do not use blocking dial as the only readiness mechanism.
- Provide `WaitReady(ctx context.Context) error`, implemented by either connection state polling or an empty `Append` readiness probe.
- Convert `[]model.DataPoint` to `[]*storagev1.DataPoint` on each `Append`.
- Add the `otelgrpc` unary client interceptor.
- Propagate W3C TraceContext when a parent context exists.

**Tracing stance for Phase 2**: the `otelgrpc` interceptor stays wired so every gRPC call still injects/forwards `traceparent` headers — this satisfies the CLAUDE.md rule that context propagation must never be skipped, and it costs effectively nothing. Phase 2 does **not** stand up trace *collection*: no OTLP exporter, no collector in compose, and no per-point spans. The global `TracerProvider` is left at its default no-op until a later phase adds an exporter. When a provider is configured later, trace at **batch** granularity (one span per flush), never per data point. For UDP/synthetic sources with no inbound request context, the flush worker starts from the component context — a real root span only materializes once a provider exists.

Metrics:

- `storage_grpc_requests_total{method,status}`
- `storage_grpc_duration_seconds{method,status}`

---

### `internal/buffer/write_buffer.go`

The core backpressure and batching layer.

Config:

```go
type Config struct {
    Capacity           int
    FlushSize          int
    FlushInterval      time.Duration
    FlushMaxRetries    int
    RetryBaseDelay     time.Duration
    AppendTimeout      time.Duration
    ShutdownDrainLimit time.Duration
}
```

Defaults:

- `BUFFER_CAPACITY=100000`
- `BUFFER_FLUSH_SIZE=1000`
- `BUFFER_FLUSH_INTERVAL_MS=500`
- `BUFFER_FLUSH_MAX_RETRIES=3`
- `BUFFER_FLUSH_RETRY_BASE_DELAY_MS=50`
- `STORAGE_APPEND_TIMEOUT_MS=1000`
- `BUFFER_SHUTDOWN_DRAIN_TIMEOUT_MS=10000`

Write path — non-blocking, called by adapters:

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

Flush loop — single goroutine, `Run(ctx context.Context) error`:

1. Maintain a local batch slice with capacity `FlushSize`.
2. On `dp := <-b.ch`, append to the local batch.
3. If `len(batch) >= FlushSize`, flush immediately.
4. On `FlushInterval` tick, flush the current batch if non-empty.
5. On `ctx.Done()`, stop accepting new work, drain up to the configured shutdown deadline, then best-effort flush the remaining batch with a fresh deadline context.
6. Set `worker_state{worker="write_buffer"}` to `0=idle`, `1=running`, or `2=error`.

Important: do not implement "wait until `len(ch) >= FlushSize`" as a condition. Channel length is only a snapshot and is not a blocking event source in Go. Size-based flush should come from accumulating a local batch as points arrive.

Flush implementation:

- Wrap each append attempt in `context.WithTimeout`.
- Retry transient gRPC errors with exponential backoff and jitter.
- Drop immediately on non-retryable error.
- On permanent failure, add `len(batch)` to `write_buffer_dropped_total`.
- Log batch size, attempt count, gRPC status, and elapsed time.

**Head-of-line blocking — bound the total retry budget.** Phase 2 runs a single flush worker, so while a batch is in its retry/backoff cycle the worker is *not* draining `ch`. With `STORAGE_APPEND_TIMEOUT_MS=1000` and a `50→100→200ms` backoff over 3 retries, a flapping storage backend can stall the drain for ~3.5s — during which the bounded channel fills and `Write` sheds to `buffer_full`. This is at-most-once working as designed, but it must be a *deliberate* bound, not an emergent one. Cap the **total wall-clock retry budget per batch** (`BUFFER_FLUSH_RETRY_BUDGET_MS`, default `750`) and abandon the batch when the budget is exhausted even if retries remain — so a slow backend degrades into bounded drops rather than an unbounded drain stall. The per-attempt timeout and per-batch budget are independent ceilings; whichever trips first ends the batch. `BUFFER_FLUSH_CONCURRENCY > 1` (deferred) would relieve this, but the budget cap is required regardless.

Metrics:

- `write_buffer_depth`
- `write_buffer_dropped_total{reason}`
- `write_buffer_flush_duration_seconds{status}`
- `write_buffer_flush_batch_size`
- `write_buffer_flush_failures_total{reason,status}`
- `write_buffer_flush_retries_total{status}`
- `worker_state{worker="write_buffer"}`

Future extension:

- `BUFFER_FLUSH_CONCURRENCY`, default `1`, can allow multiple flush workers later. Keep Phase 2 at one worker for simpler correctness, but do not bake in assumptions that make parallel flush impossible.

---

### `internal/adapter/dogstatsd.go`

UDP listener on `DOGSTATSD_PORT` (default `8125`).

Supported protocol subset:

```text
metric.name:value|type[|@sample_rate][|#tag1:val1,tag2:val2]
```

Supported types:

- `g` — gauge
- `c` — counter
- `ms` — timer

All points are stored as raw time-series values with tag `statsd_type=g/c/ms`.

Parsing details:

- A single UDP datagram may contain multiple newline-separated metrics.
- Timestamp each parsed point with receive/parse time: `time.Now().UnixNano()`.
- Parse metric name before `:`.
- Parse value between `:` and the first `|`.
- Parse type from the first type field.
- Parse sample rate from `@`.
- Parse tags from `#`, split on `,`, then `:` for key/value.
- Tags are unordered maps.

Sample-rate behavior:

- For **counters (`c`)** only, store `value / sample_rate` when sample rate is present. A sampled count of 1 at `@0.5` represents 2 true events, so scaling up reconstructs the estimated true count.
- For **gauges (`g`)**, keep the raw value — a gauge is a current-state reading, sampling doesn't change its magnitude.
- For **timers (`ms`)**, keep the raw value — **do not** divide by sample rate. Sample rate on a timer reduces the *number of observations* transmitted, not the magnitude of each one; dividing a latency by `sample_rate` would fabricate a larger latency. Micius stores raw per-observation values (not pre-aggregated distributions), so the only correct action is to keep each sampled `ms` value unscaled. The lost observation *weight* has no home in the current schema and is intentionally dropped in Phase 2.
- Reject sample rates `<= 0` or `> 1`.

Tag behavior:

- Phase 2 supports key/value DogStatsD tags only.
- Bare tags without `:` are rejected as `ErrInvalidLine`.
- This is an explicit Micius-supported subset, not full DogStatsD compatibility.

Key functions:

- `ParseLine(line string, now time.Time) (model.DataPoint, error)` — exported for unit testing
- `Run(ctx context.Context) error` — opens UDP conn, reads packets, splits lines, parses, and calls `buf.Write`

Runtime behavior:

- Parse errors increment a parse error counter and continue.
- `ErrBufferFull` increments adapter-level drop metrics and continues.
- UDP receive errors caused by shutdown return cleanly.

Metrics:

- `dogstatsd_packets_received_total`
- `dogstatsd_lines_received_total`
- `dogstatsd_parse_errors_total`
- `dogstatsd_points_accepted_total`
- `dogstatsd_dropped_total{reason}`

---

### `internal/adapter/synthetic.go`

This is the project's **primary workload source**, not a test fixture. Because real production metrics are unavailable, the synthetic adapter has to produce signals worth alerting on and, later, worth an agent reasoning about. It is a deterministic, scenario-driven generator: declarative seasonality, correlated series, and a timeline of injectable anomalies — each anomaly carrying a **ground-truth label** so Phase 3 alerting and the future agentic layer can be *scored* against known incidents.

Determinism is a hard requirement: a fixed `Seed` plus a fixed scenario must reproduce the exact same series and the exact same anomaly timeline on every run. Value generation is a pure function of `(series, t)` — no shared mutable state between goroutines — so correlated drivers and regimes are reproducible without locking.

Config:

```go
type SyntheticConfig struct {
    Enabled      bool
    Seed         int64    // fixed seed → reproducible runs
    ScenarioPath string   // optional YAML scenario; empty → built-in default scenario
    Scenario     Scenario // parsed from ScenarioPath, or the built-in default
}

type Scenario struct {
    Name    string
    Groups  []CorrelationGroup // shared drivers; series reference a group by name
    Series  []SeriesSpec
    Regimes []Regime           // anomaly timeline; each entry is a ground-truth label
}

type SeriesSpec struct {
    Name        string
    Tags        map[string]string
    IntervalMs  int             // per-series emit cadence (default SYNTHETIC_INTERVAL_MS)
    Baseline    float64         // mean value
    Seasonality []Seasonality   // summed seasonal components (diurnal, weekly, …)
    NoiseStdDev float64         // gaussian noise as a fraction of Baseline
    GroupRef    string          // optional: CorrelationGroup this series follows
}

type Seasonality struct {
    PeriodSec float64           // 86400 = diurnal, 604800 = weekly
    Amplitude float64
    PhaseSec  float64           // horizontal shift, lets correlated series lead/lag
}

type CorrelationGroup struct {
    Name      string
    PeriodSec float64           // period of the shared driver signal
    Amplitude float64
    Strength  float64           // 0..1 — how strongly members track the driver
}

type Regime struct {
    Label       string          // stable id emitted as ground truth, e.g. "disk-fill-1"
    Type        RegimeType      // spike | level_shift | drift | flatline | gap
    Target      string          // SeriesSpec.Name (or GroupRef) affected
    StartSec    float64         // offset from generator start
    DurationSec float64
    Magnitude   float64         // interpretation depends on Type (see below)
}

type RegimeType string

const (
    RegimeSpike      RegimeType = "spike"       // transient additive bump for the window
    RegimeLevelShift RegimeType = "level_shift" // additive offset held for the window
    RegimeDrift      RegimeType = "drift"       // linear ramp 0 → Magnitude over the window
    RegimeFlatline   RegimeType = "flatline"    // hold last value constant (stuck sensor)
    RegimeGap        RegimeType = "gap"         // emit no points during the window (missing data)
)
```

Value generation — a pure function of `(SeriesSpec, t)`:

```text
base(t)   = Baseline + Σ Amplitudeᵢ · sin(2π·(t − PhaseSecᵢ) / PeriodSecᵢ)
driver(t) = Strength · Amplitude · sin(2π·t / PeriodSec)   // 0 if no GroupRef
noise(t)  = NoiseStdDev · Baseline · randn(seed, series, t)
raw(t)    = base(t) + driver(t) + noise(t)
value(t)  = applyRegimes(raw(t), t)
```

Regime semantics (`applyRegimes` walks the timeline; a series may have several, overlapping is allowed):

| Type | Effect during `[StartSec, StartSec+DurationSec)` |
|------|--------------------------------------------------|
| `spike` | `value += Magnitude` (use a short duration for a transient blip) |
| `level_shift` | `value += Magnitude` for the whole window, then returns to baseline |
| `drift` | `value += Magnitude · (t − StartSec) / DurationSec` (linear ramp) |
| `flatline` | emit the value sampled at `StartSec`, ignoring `base`/`noise` |
| `gap` | emit nothing — the series goes dark, exercising missing-data handling |

Defaults:

- `SYNTHETIC_ENABLED=true`
- `SYNTHETIC_SEED=42`
- `SYNTHETIC_INTERVAL_MS=1000` (per-series default when `SeriesSpec.IntervalMs` is unset)
- `SYNTHETIC_SCENARIO_PATH` unset → a built-in default scenario ships in-binary: a few correlated host series with diurnal seasonality and one `level_shift` and one `spike` regime, so `make up` produces something alertable with zero config.

Example scenario YAML (`scenarios/disk-fills-up.yaml`):

```yaml
name: disk-fills-up
groups:
  - name: host-load
    period_sec: 86400
    amplitude: 20
    strength: 0.7
series:
  - name: disk.used_percent
    tags: { host: web-01, region: us-east-1 }
    baseline: 45
    noise_std_dev: 0.02
    group_ref: host-load
    seasonality:
      - { period_sec: 86400, amplitude: 5 }
  - name: cpu.load
    tags: { host: web-01, region: us-east-1 }
    baseline: 30
    noise_std_dev: 0.05
    group_ref: host-load
regimes:
  - label: disk-fill-1
    type: drift
    target: disk.used_percent
    start_sec: 120
    duration_sec: 600   # ramps disk from 45% toward 90% over 10 min
    magnitude: 45
  - label: cpu-spike-1
    type: spike
    target: cpu.load
    start_sec: 300
    duration_sec: 30
    magnitude: 60
```

Runtime behavior:

- `Run(ctx context.Context) error` parses the scenario (file or built-in), then starts one goroutine per `SeriesSpec`.
- Each goroutine ticks at its `IntervalMs`; the tick timestamp is `TimestampNs`.
- Group drivers are pure functions of `t` — no inter-goroutine coordination needed for correlation.
- A regime that is currently active sets `scenario_active{scenario,type}=1` and increments `synthetic_anomaly_injected_total{type,series}` on each emitted point inside its window; `gap` regimes suppress emission entirely.
- On `ErrBufferFull`, increment the synthetic drop counter and continue.
- Ground-truth labels (`Regime.Label`, type, target, window) are logged at scenario start at INFO so the active incident timeline is recoverable from logs alone — this is the eval oracle the agentic phase will read.

Metrics:

- `synthetic_points_emitted_total{metric}`
- `synthetic_dropped_total{metric,reason}`
- `scenario_active{scenario,type}` — gauge, `1` while a regime of that type is in its window
- `synthetic_anomaly_injected_total{type,series}` — counter of points emitted under an active regime

---

### `cmd/ingestion/main.go`

Wires everything together:

1. Load config from environment variables.
2. Configure `slog` with JSON handler in production and text handler in development.
3. Create storage gRPC client from `STORAGE_GRPC_ADDR`.
4. Wait up to 5s for storage readiness using `WaitReady`.
5. Create `WriteBuffer`.
6. Create enabled adapters: DogStatsD and Synthetic by default.
7. Start Prometheus metrics HTTP server on `METRICS_PORT` (default `9092`).
8. Run all components under a shared `signal.NotifyContext`.
9. On SIGTERM/SIGINT:
   - cancel adapter contexts so no new points enter the buffer
   - allow the write buffer to drain for `BUFFER_SHUTDOWN_DRAIN_TIMEOUT_MS`
   - flush remaining points with a fresh shutdown deadline context
   - close the gRPC connection

Do not hardcode service addresses.

---

## Tests

### `internal/storage/client_test.go`

- `TestAppendConvertsDataPoints`: verify metric name, tags, timestamp, and value are converted to proto correctly.
- `TestAppendRecordsMetrics`: verify request counters and duration observations.
- `TestRetryableStatusClassification`: verify retryable vs non-retryable status classification.

### `internal/buffer/write_buffer_test.go`

- `TestBackpressure`: fill buffer to `Capacity`, assert `Write` returns `ErrBufferFull`, assert drop counter increments.
- `TestFlushOnSize`: write `FlushSize` items, verify flush fires before interval elapses.
- `TestFlushOnInterval`: write one item, verify flush fires within `FlushInterval + tolerance`.
- `TestRetryAndDrop`: storage stub always returns retryable failure; after max retries, batch is dropped and worker remains unblocked.
- `TestNonRetryableDrop`: storage stub returns non-retryable status; assert no retries.
- `TestShutdownDrainsRemainingBatch`: cancel context after enqueuing points; assert remaining points are flushed with shutdown deadline.
- `TestNoMetricCollectorCollisions`: use isolated Prometheus registries in tests.

### `internal/adapter/dogstatsd_test.go`

- `TestDogStatsDParse`: table-driven tests for gauge, counter, timer, tags, sample rate, and timestamp.
- `TestDogStatsDParseSampleRate`: only counters (`c`) are scaled by sample rate; timers (`ms`) and gauges (`g`) keep the raw value.
- `TestDogStatsDParseInvalid`: missing `:`, missing `|`, empty metric name, unsupported type, invalid sample rate, bare tag.
- `TestDogStatsDMultiLinePacket`: one UDP packet with multiple lines produces multiple points.

### `internal/adapter/synthetic_test.go`

- `TestSyntheticEmits`: start adapter, read from a stub buffer, assert points are emitted within deadline.
- `TestSyntheticDropsOnBufferFull`: stub buffer returns `ErrBufferFull`; assert adapter continues and increments drop metrics.
- `TestSyntheticDeterministic`: same `Seed` + scenario produces an identical value sequence across two runs (value generation is a pure function of `(series, t)`).
- `TestScenarioYAMLParse`: a scenario YAML round-trips into `Scenario`/`SeriesSpec`/`Regime` structs with expected fields.
- `TestRegimeApplication`: table-driven over `spike`/`level_shift`/`drift`/`flatline`/`gap` — assert the value (or emission, for `gap`) inside the window matches the regime semantics and returns to baseline after.

### `internal/adapter/integration_test.go` (`//go:build integration`)

- `TestEndToEnd`: starts a Go test-only gRPC server implementing `StorageServiceServer`, no Docker required.
- Sends 50 DogStatsD UDP lines and verifies the stub receives them after buffer flush.
- Starts Synthetic adapter for 2s and verifies at least two batches are received.

The Go gRPC server implementation is test-only. Production Go services remain clients only.

---

## Environment Variables

Additions for ingestion:

| Variable | Default | Description |
|----------|---------|-------------|
| `STORAGE_GRPC_ADDR` | `localhost:50051` | Rust storage engine address |
| `DOGSTATSD_PORT` | `8125` | UDP listener port |
| `METRICS_PORT` | `9092` | Prometheus `/metrics` listen port |
| `BUFFER_CAPACITY` | `100000` | Write buffer max points |
| `BUFFER_FLUSH_SIZE` | `1000` | Flush when local batch reaches this size |
| `BUFFER_FLUSH_INTERVAL_MS` | `500` | Flush interval for partial batches |
| `BUFFER_FLUSH_MAX_RETRIES` | `3` | Max retry attempts per batch |
| `BUFFER_FLUSH_RETRY_BASE_DELAY_MS` | `50` | Base exponential backoff delay |
| `BUFFER_FLUSH_RETRY_BUDGET_MS` | `750` | Total wall-clock retry budget per batch — bounds flush-worker head-of-line stall |
| `BUFFER_SHUTDOWN_DRAIN_TIMEOUT_MS` | `10000` | Best-effort shutdown drain budget |
| `STORAGE_APPEND_TIMEOUT_MS` | `1000` | Timeout per storage append attempt |
| `SYNTHETIC_ENABLED` | `true` | Enable synthetic data generator |
| `SYNTHETIC_SEED` | `42` | Fixed RNG seed — reproducible series and anomaly timeline |
| `SYNTHETIC_SCENARIO_PATH` | — | YAML scenario file; unset uses the built-in default scenario |
| `SYNTHETIC_INTERVAL_MS` | `1000` | Default per-series emit interval when `IntervalMs` is unset |

---

## Load Test Progression

Understanding the concurrency model is critical for designing meaningful load tests. The storage engine faces write concurrency only when multiple callers invoke `Append()` simultaneously. With one ingestion instance and one flush worker, the engine sees one sequential writer.

### Concurrency model at each layer

```text
[100 UDP senders]
      |
      v
DogStatsD adapter
      |
      v
Write buffer (1 flush worker in Phase 2)
      |
      v
Rust storage engine
      |
      +-- concurrent writers only from multiple ingestion instances
      +-- or from future BUFFER_FLUSH_CONCURRENCY > 1
      +-- read/write concurrency from simultaneous Query() calls
```

### Phase 2 — two independent tests

**Test 1: ingestion pipeline throughput** (`bench/load -mode=dogstatsd`)

Add a DogStatsD mode to `bench/load`, using the existing module. It spawns N goroutines sending UDP packets to the ingestion service.

Measures:

- UDP receive throughput
- line parse throughput
- write buffer saturation rate
- flush batch size distribution
- flush latency
- storage append latency from one ingestion writer

```bash
go run ./bench/load -mode=dogstatsd -workers=100 -addr=localhost:8125 -duration=60s
```

**Test 2: storage engine concurrent write throughput** (`bench/load -workers=100`)

Already implemented. This bypasses ingestion and calls `Append()` directly from many goroutines. It exercises WAL group commit, shard parallelism, and memtable contention.

```bash
go run ./bench/load -workers=100 -addr=localhost:50051 -duration=60s
```

### Future horizontal scale

The realistic production scenario is multiple ingestion instances flushing concurrently to the same storage engine:

```text
[clients] -> ingestion A --+
[clients] -> ingestion B --+--> Rust storage engine
[clients] -> ingestion C --+
```

This is deferred. It requires Docker Compose changes and is more meaningful once Phase 3 query verification exists.

---

## Deferred Hardening (Known Gaps)

These were identified during planning and **deliberately deferred** out of Phase 2 to keep the phase focused on the write path and the synthetic simulation engine. Each is a real production concern, scoped to a later pass (Phase 2.5) rather than silently omitted. None of them block the Phase 2 gate.

| Gap | Why it matters | Deferred plan |
|-----|----------------|---------------|
| **Kernel UDP receive drops** | A single-reader UDP listener overflows the socket buffer *below* userspace under load — `dogstatsd_packets_received_total` cannot count what `recvfrom` never returns, so the loss is invisible. Ironic for an observability platform. | Set a large `SO_RCVBUF`, expose a `dogstatsd_udp_receive_errors_total` / buffer-size gauge scraped from `/proc/net/udp`, and consider `SO_REUSEPORT` with a reader pool. |
| **Liveness / readiness endpoints** | "Production-like" + compose healthchecks want `/healthz` and `/readyz` distinct from `/metrics`. `WaitReady` already produces the readiness signal. | Add `/healthz` (process up) and `/readyz` (storage reachable) to the metrics HTTP server; wire compose `healthcheck`. |
| **Ingest-lag / freshness metric** | The headline SLO for a metrics platform is data staleness — time from point creation to successful append — which `flush_duration` does not capture. | Add a `write_buffer_ingest_lag_seconds` histogram measured at flush success (`now − point.TimestampNs`). |
| **Series cardinality guard** | Unbounded series cardinality is the classic metrics-platform cost/blowup failure mode; nothing in ingestion bounds it today. | Add a `max_series` limiter with `write_buffer_dropped_total{reason="cardinality"}`. |

> The two **correctness** issues found in review — counter-only sample-rate scaling (`ms`/`g` stay raw) and the bounded per-batch retry budget — are **not** in this table: they are fixed inline in Phase 2 (see the DogStatsD sample-rate and flush-implementation sections), not deferred.

---

## Verification

Phase 2 gate tests:

```bash
cd ingestion
go test ./internal/storage/... -race
go test ./internal/buffer/... -race
go test ./internal/adapter/... -race
go test ./... -tags integration -run TestEndToEnd -race
```

Smoke test with real storage engine:

```bash
make up
DOGSTATSD_PORT=8125 STORAGE_GRPC_ADDR=localhost:50051 go run ./cmd/ingestion
echo "test.metric:42|g|#host:local" | nc -u -w1 localhost 8125
```

Check:

- ingestion logs show accepted/flushed points
- `localhost:9092/metrics` exposes buffer, DogStatsD, synthetic, and gRPC metrics
- storage engine metrics at `localhost:9091/metrics` show append activity

Load test:

```bash
make up
go run ./bench/load -mode=dogstatsd -workers=100 -addr=localhost:8125 -duration=60s
go run ./bench/load -workers=100 -addr=localhost:50051 -duration=60s
```

Compare ingestion pipeline throughput against direct storage throughput. They measure different bottlenecks and should not be interpreted as the same benchmark.
