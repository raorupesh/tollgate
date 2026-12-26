# Architecture

Tollgate is a single Go binary that sits between instrumented services and one or more trace
backends. It accepts OTLP over gRPC and HTTP, keeps every error and slow trace, samples the
rest, removes sensitive data, and pushes back instead of crashing when a backend is
overloaded.

- [System context](#system-context)
- [Components](#components)
- [Request lifecycle](#request-lifecycle)
- [Backpressure](#backpressure)
- [Tail sampling](#tail-sampling)
- [Exporters, retry and the disk queue](#exporters-retry-and-the-disk-queue)
- [Concurrency model](#concurrency-model)
- [Memory bounds](#memory-bounds)
- [Startup, hot reload and shutdown](#startup-hot-reload-and-shutdown)
- [Package map](#package-map)

Step-by-step diagrams of each workflow are in [WORKFLOWS.md](WORKFLOWS.md), and ER diagrams
of the data Tollgate handles are in [DATA_MODEL.md](DATA_MODEL.md). Design decisions and their
trade-offs are recorded as ADRs in [`adr/`](adr/).

## System context

```mermaid
flowchart LR
  subgraph Producers
    A[Services with OTel SDKs<br/>gRPC or HTTP exporters]
    G[GenAI apps<br/>prompts in spans]
  end
  A -- OTLP/gRPC :4317 --> T
  A -- OTLP/HTTP :4318 --> T
  G -- OTLP --> T
  T[[Tollgate]]
  T -- OTLP/HTTP --> C[(Causeway<br/>RCA backend)]
  T -- OTLP/gRPC or HTTP --> B[(Second backend)]
  P[Prometheus] -- scrape /metrics :8888 --> T
  K[Orchestrator] -- /healthz /readyz --> T
  O[Operator] -- YAML config, hot reload --> T
```

Causeway only accepts OTLP/HTTP, so Tollgate also works as a protocol bridge: gRPC-only
exporters can feed it.

## Components

```mermaid
flowchart LR
  subgraph Receivers["Receivers (admission, synchronous)"]
    RG[gRPC receiver<br/>tap-handle auth]
    RH[HTTP receiver<br/>auth, media, size]
    AD{{Admitter<br/>rate limit, enqueue}}
    RG --> AD
    RH --> AD
  end
  AD -- TryPut, never blocks --> Q[(Ingest queue<br/>bounded by requests and spans)]
  subgraph Workers["Pipeline workers (N = GOMAXPROCS)"]
    RD[Redactor<br/>keys, values, GenAI]
    FL[Flatten to spans]
    RD --> FL
  end
  Q --> RD
  FL --> TS[Tail sampler<br/>buffer by trace ID]
  TS -- kept spans --> BA[Batcher<br/>spans, bytes, wait]
  BA -- fan-out --> E1[Exporter: causeway<br/>queue, workers, retry]
  BA -- fan-out --> E2[Exporter: secondary]
  E1 -. spill and replay .- DQ[(Disk queue)]
  E1 --> C[(Backend)]
  E2 --> C2[(Backend)]
  ADM[Admin server<br/>/metrics /healthz /readyz /debug/pprof]
  CFG[Config watcher<br/>fsnotify] -. hot reload .-> AD
  CFG -. hot reload .-> RD
  CFG -. hot reload .-> TS
```

| Component | Responsibility | Code |
|---|---|---|
| gRPC receiver | `TraceService/Export`. Authenticates in the `InTapHandle` (before the message is read), enforces `MaxRecvMsgSize` on the decompressed message, and serves `grpc.health.v1`. | [`internal/receiver/grpc.go`](../internal/receiver/grpc.go) |
| HTTP receiver | `POST /v1/traces`, protobuf or JSON, gzip. Authenticates first, then applies a compressed size limit (`MaxBytesReader`), a decompressed size limit (`LimitReader`), and decodes. | [`internal/receiver/http.go`](../internal/receiver/http.go) |
| Admitter | Shared admission: draining check, rate limit (all-or-nothing token reservation), and a non-blocking enqueue. Returns retryable errors with a retry hint. | [`internal/receiver/admission.go`](../internal/receiver/admission.go) |
| Ingest queue | Bounded FIFO by request count **and** total spans. `TryPut` never blocks. | [`internal/pipeline/queue.go`](../internal/pipeline/queue.go) |
| Rate limiter | `x/time/rate` token buckets per tenant or per `service.name`, LRU-capped. | [`internal/pipeline/ratelimit.go`](../internal/pipeline/ratelimit.go) |
| Redactor | Attribute key rules, value detectors (email, bearer, JWT, cards with Luhn check), GenAI content. Rules are compiled once and swapped atomically on reload. | [`internal/pipeline/redact.go`](../internal/pipeline/redact.go) |
| Tail sampler | Buffers spans per trace, decides after `decision_wait`, hard memory caps, decision cache. | [`internal/pipeline/tailsampler.go`](../internal/pipeline/tailsampler.go) |
| Floor policy | Minimum kept SERVER/CONSUMER spans per (service, minute), spread across the minute. | [`internal/pipeline/floor.go`](../internal/pipeline/floor.go) |
| Batcher | Groups kept spans into export requests (max spans, max bytes, max wait). | [`internal/pipeline/batcher.go`](../internal/pipeline/batcher.go) |
| Exporters | OTLP/HTTP and OTLP/gRPC senders, retry classification per the OTLP spec, backoff with jitter, disk queue. | [`internal/exporter/`](../internal/exporter/) |
| Admin | Prometheus metrics (private registry), liveness, readiness, opt-in pprof, optional bearer auth. | [`internal/admin/admin.go`](../internal/admin/admin.go) |
| App | Wiring, ordered startup and shutdown, hot reload. | [`internal/app/app.go`](../internal/app/app.go) |

## Request lifecycle

```mermaid
sequenceDiagram
  autonumber
  participant SDK as OTel SDK
  participant R as Receiver
  participant A as Admitter
  participant Q as Ingest queue
  participant W as Worker
  participant S as Tail sampler
  participant B as Batcher
  participant E as Exporter
  participant BE as Backend

  SDK->>R: Export(request)
  R->>R: authenticate (bearer token → tenant)
  alt invalid token
    R-->>SDK: 401 / UNAUTHENTICATED (body never decoded)
  end
  R->>R: size limits, decompress, decode
  R->>A: Admit(tenant, resourceSpans)
  A->>A: reserve rate-limit tokens
  alt over limit
    A-->>SDK: 429 + Retry-After / RESOURCE_EXHAUSTED + RetryInfo
  end
  A->>Q: TryPut (non-blocking)
  alt queue full
    A->>A: cancel token reservation
    A-->>SDK: 429 + Retry-After / RESOURCE_EXHAUSTED + RetryInfo
  end
  A-->>SDK: 200 OK (accepted)
  Q->>W: Get
  W->>W: redact in place
  W->>S: Add(flattened spans)
  Note over S: buffered until decision_wait,<br/>then keep or drop the whole trace
  S->>B: kept spans
  B->>E: batch (on max spans, bytes or wait)
  E->>BE: OTLP export
  alt retryable failure
    E->>E: backoff + jitter (honours Retry-After), or spill to disk
  end
```

Accepting a request means it was **queued**, not exported. That is the same contract as the
OpenTelemetry Collector with a queue. A crash between acceptance and export loses what is in
memory; the disk queue narrows that window for data already past the batcher.

## Backpressure

Every stage downstream of the ingest queue hands off with a **blocking, bounded** send. The
only non-blocking step is `TryPut` at the front door. A slow backend therefore propagates
upstream until the receivers answer with a retryable rejection, and memory never grows past
the configured caps.

```mermaid
flowchart RL
  BE[(Backend slow or down)] -- retries hold exporter workers --> EQ[Exporter queue full]
  EQ -- Submit blocks --> BA[Batcher blocks]
  BA -- Add blocks --> TS[Sampler sink blocks]
  TS -- workers block --> Q[Ingest queue fills]
  Q -- TryPut fails --> R[Receivers: 429 + Retry-After<br/>RESOURCE_EXHAUSTED + RetryInfo]
  Q -- utilisation > watermark --> RZ[/readyz → 503<br/>load balancer shifts traffic/]
```

An exporter with `queue_full_policy: drop` also cuts the chain: when its queue is full,
`Submit` returns at once and the batch goes to its disk queue, or is dropped and counted
(`exporter_spans_failed_total{reason="queue_full"}`). That keeps one slow backend from
holding up the others, at the cost of that backend's data
([ADR 0010](adr/0010-exporter-queue-full-policy.md)).

With a **disk queue** the chain is cut at the exporter instead. A failed batch is written to
disk, and while the backend is marked unhealthy new batches go straight to disk. Clients keep
getting 200 until the disk queue reaches `max_bytes`; after that batches are dropped and
counted. The replayer drains the disk queue in the background, and its first success marks
the backend healthy again.

Retry semantics follow the [OTLP specification](https://opentelemetry.io/docs/specs/otlp/):

| Transport | Retryable | Not retryable |
|---|---|---|
| HTTP (Tollgate as exporter) | 429, 502, 503, 504, network errors; honours `Retry-After` (seconds or HTTP-date, capped at 5 min) | every other 4xx/5xx |
| gRPC (Tollgate as exporter) | `CANCELLED`, `DEADLINE_EXCEEDED`, `ABORTED`, `OUT_OF_RANGE`, `UNAVAILABLE`, `DATA_LOSS`; `RESOURCE_EXHAUSTED` **only with** `RetryInfo`; honours `RetryInfo.retry_delay` | everything else |
| Tollgate as receiver | queue full / rate-limited → 429 + `Retry-After`, or `RESOURCE_EXHAUSTED` + `RetryInfo`; draining → 503 / `UNAVAILABLE` + retry hint | auth (401 / `UNAUTHENTICATED`), decode (400 / `INVALID_ARGUMENT`), too large (413) |

## Tail sampling

```mermaid
stateDiagram-v2
  [*] --> Buffered: first span of a trace
  Buffered --> Buffered: more spans (same trace ID)
  Buffered --> Deciding: decision_wait elapsed, root seen
  Buffered --> AwaitingRoot: decision_wait elapsed, no root yet
  AwaitingRoot --> Deciding: root arrives
  AwaitingRoot --> Deciding: max_decision_wait elapsed
  Buffered --> Deciding: memory cap hit (oldest trace, early)
  AwaitingRoot --> Deciding: memory cap hit (evicted first)
  Buffered --> Deciding: shutdown flush
  Deciding --> Kept: error, latency, debug, probabilistic or floor
  Deciding --> Dropped: no policy matched
  Kept --> CachedKeep: remember "keep" for decision_cache_ttl
  Dropped --> CachedDrop: remember "drop"
  CachedKeep --> CachedKeep: late span kept
  CachedDrop --> CachedDrop: late span dropped
  CachedDrop --> CachedKeep: late ERROR span, slow root or debug span (override)
  CachedKeep --> [*]: TTL or size eviction
  CachedDrop --> [*]: TTL or size eviction
```

A trace whose root has not arrived when `decision_wait` ends waits for it, up to
`max_decision_wait`. A late span that would have kept a dropped trace overrides the cached
drop; spans dropped before it are not recovered
([ADR 0008](adr/0008-late-override-and-root-wait.md)).

Policies are evaluated in this order. The first match gives the metric `reason`, but the
floor always sees every trace so its counts stay correct.

1. **Error:** any span has status `ERROR`.
2. **Latency:** the root span is slower than the service's rolling p99 (window of the last
   1000 roots, recomputed every window/10 observations), or slower than an optional absolute
   `threshold`.
3. **Debug:** a span or resource carries a configured attribute (and value).
4. **Probabilistic:** a deterministic hash of the trace ID falls below `p` (per-service
   overrides allowed). Because it is deterministic, every replica, and every late span,
   reaches the same probabilistic decision. The other policies depend on which spans a
   replica holds, so several replicas need trace-ID routing in front
   ([ADR 0007](adr/0007-replicas-need-trace-id-routing.md)).
5. **Floor:** the [Causeway floor policy](SAMPLING.md#the-causeway-floor-policy) needs the
   trace.

## Exporters, retry and the disk queue

```mermaid
flowchart TD
  S[Submit batch] --> R{queue has room?}
  R -- yes --> Q[exporter queue]
  R -- "no, queue_full_policy: block" --> WQ[wait for room] --> Q
  R -- "no, queue_full_policy: drop" --> DQ{disk queue?}
  DQ -- yes --> SP
  DQ -- no --> D3[failed_total reason=queue_full]
  Q --> W[worker]
  W --> H{backend healthy?}
  H -- no, disk queue on --> SP[spill to disk]
  H -- yes --> X[send]
  X -- ok --> OK[exported_total++, healthy=true]
  X -- permanent error --> D1[failed_total reason=http_4xx etc.]
  X -- retryable --> BO{elapsed + backoff<br/>< max_elapsed_time?}
  BO -- yes --> WAIT[wait backoff or server delay] --> X
  BO -- no --> F{disk queue?}
  F -- yes --> SP
  F -- no --> D2[failed_total reason=retry_exhausted]
  SP --> RP[replayer: oldest first,<br/>exponential back-off while failing]
  RP -- success --> OK
```

The disk queue stores one file per batch. Each file is written to a temp file, fsynced, then
renamed, so a crash leaves either the whole batch or nothing; stray `*.tmp` files are removed
on start. Files are `0600` inside a `0700` directory. Delivery is at-least-once: a crash
between send and delete can duplicate a batch, and trace backends tolerate duplicate spans.
Data reaches the disk queue only **after** redaction.

## Concurrency model

| Goroutine(s) | Count | Owner / stop signal |
|---|---|---|
| gRPC server, HTTP server, admin server | stdlib / grpc-go managed | `GracefulStop` / `Shutdown` |
| Pipeline workers | `pipeline.workers` (default GOMAXPROCS) | exit when the ingest queue is closed and drained |
| Sampler ticker | 1 | `samplerStop` channel |
| Batcher | 1 | input channel closed |
| Exporter workers | `exporters[].workers` each | exporter queue closed |
| Disk replayer | 1 per exporter with a disk queue | `stop` channel |
| Config watcher | 1 | context cancel |

The tail sampler is split into `sampling.shards` shards by trace ID (default one per CPU).
Each shard has its own mutex, buffer and decision cache, so pipeline workers handling
different traces do not contend. The latency windows and the floor policy are shared and
guarded by one `policyMu`, taken only while a trace is evaluated; the lock order is shard,
then `policyMu` ([ADR 0009](adr/0009-sharded-tail-sampler.md)). Other shared state is
protected by one mutex per component (rate limiter, disk queue) or by atomics (redaction
rules and the sampling config use `atomic.Pointer`; health flags and queue span counts use
atomics). The end-to-end tests run under `goleak`, and CI runs every test with `-race`.

## Memory bounds

| Buffer | Bound | Over the bound |
|---|---|---|
| Request body | `receivers.max_request_bytes`, after decompression | 413 / `RESOURCE_EXHAUSTED` (not retryable) |
| Ingest queue | `pipeline.queue_size` requests **and** `pipeline.queue_max_spans` spans | retryable 429 / `RESOURCE_EXHAUSTED` |
| Sampler buffer | `sampling.max_traces` **and** `sampling.max_spans`, split evenly across shards; a trace stays at most `max_decision_wait` | oldest trace in the shard decided early (`sampler_evictions_total`) |
| Decision cache | `sampling.decision_cache_size`, split evenly across shards | FIFO eviction |
| Latency windows | `latency.max_services` × `window_size` | LRU eviction of services |
| Floor buckets | `floor.max_services` × 3 minutes | new services are not tracked |
| Rate-limit buckets | `rate_limit.max_keys` | LRU eviction |
| Batcher | `batch.max_spans` / `batch.max_bytes` | flush |
| Exporter queue | `exporters[].queue_size` batches | `block`: `Submit` waits (backpressure); `drop`: spill to disk or drop |
| Disk queue | `exporters[].disk_queue.max_bytes` | batch dropped (`diskqueue_dropped_total{reason="full"}`) |
| Metric labels | tenant labels come from configured tenants only; nothing comes from span data | n/a |

## Startup, hot reload and shutdown

**Startup** wires components from the back (exporters) to the front (receivers), so nothing
accepts data before its consumer runs. All listeners are bound in `app.New`, so a port
conflict fails startup cleanly before anything starts.

**Hot reload** watches the config file's *directory* (so editors that save by rename, and
Kubernetes ConfigMap symlink swaps, are seen), debounces events, and ignores the change
unless the content hash changed. It parses and validates the file and applies the
reloadable sections: `rate_limit`, `redaction` and `sampling`. An invalid file is logged and
the previous config stays in effect. Changes to other sections are logged as
"restart required".

**Shutdown** (SIGINT or SIGTERM) drains front to back within `shutdown_timeout`:

```mermaid
sequenceDiagram
  participant OS
  participant App
  OS->>App: SIGTERM
  App->>App: draining: new requests get 503/UNAVAILABLE, /readyz → 503
  App->>App: stop receivers (finish in-flight requests)
  App->>App: close ingest queue, wait for workers
  App->>App: stop sampler ticker, flush: decide every buffered trace
  App->>App: close batcher (final flush)
  App->>App: close exporter queues, wait for workers
  Note over App: deadline reached → cancel the hard context:<br/>in-flight retries stop, batches spill to disk<br/>(or are counted as dropped)
  App->>App: stop admin server last (metrics visible while draining)
```

## Package map

```
cmd/tollgate/          entrypoint, flags (-config -validate -version -hash-token -no-reload)
internal/app/          wiring, lifecycle, hot reload, end-to-end tests
internal/config/       YAML schema, defaults, validation, file watcher
internal/auth/         bearer tokens → tenants (SHA-256 digests only)
internal/receiver/     gRPC and HTTP receivers, shared admission
internal/pipeline/     queue, rate limit, redaction, card detector, tail sampler,
                       latency tracker, floor policy, decision cache, batcher, workers
internal/exporter/     OTLP/HTTP and OTLP/gRPC senders, retry/backoff, disk queue
internal/otlpjson/     OTLP/JSON codec (hex IDs)
internal/spans/        flatten/regroup between OTLP nesting and per-span values
internal/telemetry/    Prometheus metrics, slog setup
internal/tlsutil/      TLS/mTLS configs with cert hot-rotation
internal/admin/        metrics, health, readiness, pprof
```
