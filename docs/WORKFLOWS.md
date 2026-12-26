# Workflows

Step-by-step diagrams of every workflow in Tollgate, each drawn from the function that
implements it. [ARCHITECTURE.md](ARCHITECTURE.md) gives the overview (system context,
components, backpressure, shutdown); this page zooms in.

| Workflow | Implemented in |
|---|---|
| [Startup](#startup) | `cmd/tollgate/main.go`, `app.New`, `app.Start` |
| [Gateway lifecycle and readiness](#gateway-lifecycle-and-readiness) | `app`, `admin` |
| [Admission: OTLP/HTTP](#admission-otlphttp) | `receiver/http.go`, `receiver/admission.go` |
| [Admission: OTLP/gRPC](#admission-otlpgrpc) | `receiver/grpc.go`, `receiver/admission.go` |
| [Redaction](#redaction) | `pipeline/redact.go`, `pipeline/creditcard.go` |
| [Tail-sampling decision](#tail-sampling-decision) | `pipeline/tailsampler.go` |
| [Floor policy](#floor-policy) | `pipeline/floor.go` |
| [Batching](#batching) | `pipeline/batcher.go` |
| [Export and retry](#export-and-retry) | `exporter/exporter.go`, `exporter/retry.go` |
| [Disk queue segment lifecycle](#disk-queue-segment-lifecycle) | `exporter/diskqueue.go`, `exporter.replayLoop` |
| [Hot reload](#hot-reload) | `config/reload.go`, `app.Reload` |
| [Change and release](#change-and-release) | [SDLC.md](SDLC.md) |

## Startup

Everything that can fail (config, secrets, TLS files, disk queue directories, ports) fails
in `app.New`, before anything starts. Components then start from the back of the pipeline to
the front, so nothing accepts data before its consumer runs.

```mermaid
sequenceDiagram
  autonumber
  participant Main as main
  participant Cfg as config
  participant New as app.New
  participant Start as app.Start

  Main->>Cfg: Load(path): read ≤ 1 MiB, strict YAML, defaults, Validate
  alt invalid
    Cfg-->>Main: every error at once
    Note over Main: exit 1
  end
  Main->>New: New(cfg)
  New->>New: auth: read token sources, keep SHA-256 digests
  New->>New: rate limiter, ingest queue, redactor (HMAC key from env)
  New->>New: exporters: senders, open disk queues (resume old batches)
  New->>New: batcher, tail sampler, workers, admitter
  New->>New: bind gRPC, HTTP and admin listeners
  alt any step fails (e.g. port in use)
    New->>New: close what was opened, in reverse
    New-->>Main: error
    Note over Main: exit 1
  end
  Main->>Start: Run(ctx)
  Start->>Start: exporters + disk replayers
  Start->>Start: batcher, sampler ticker, pipeline workers
  Start->>Start: admin server, then gRPC and HTTP receivers
  Start->>Start: config watcher (unless -no-reload)
  Note over Start: "tollgate started": accepting traffic
```

## Gateway lifecycle and readiness

`/healthz` is always 200 while the process serves. `/readyz` tells the load balancer whether
to send more traffic.

```mermaid
stateDiagram-v2
  [*] --> Starting
  Starting --> Failed: invalid config, missing secret, port in use
  Failed --> [*]: exit 1
  Starting --> Ready: all components started
  Ready --> Saturated: ingest queue utilisation > ready_high_watermark
  Saturated --> Ready: queue drains below the watermark
  Ready --> Draining: SIGTERM or SIGINT
  Saturated --> Draining: SIGTERM or SIGINT
  Draining --> Stopped: pipeline drained, or shutdown_timeout reached
  Stopped --> [*]: exit 0, or 1 if shutdown had errors

  Ready: /readyz 200, requests accepted
  Saturated: /readyz 503, still accepting until the queue is full
  Draining: /readyz 503, new requests get 503 or UNAVAILABLE
```

## Admission: OTLP/HTTP

`POST /v1/traces`. Each check runs only if the previous one passed, cheapest first:
authentication happens before the body is read.

```mermaid
flowchart TD
  A[POST /v1/traces] --> M{method POST?}
  M -- no --> R405[405 + Allow: POST]
  M -- yes --> AU{valid bearer token?}
  AU -- no --> R401[401 + WWW-Authenticate<br/>body never read]
  AU -- yes --> CT{Content-Type proto or JSON?<br/>Content-Encoding gzip or identity?}
  CT -- no --> R415[415]
  CT -- yes --> SZ{body ≤ max_request_bytes<br/>compressed and decompressed?}
  SZ -- no --> R413[413, not retryable]
  SZ -- "unreadable or bad gzip" --> R400a[400]
  SZ -- yes --> DE{decodes as<br/>ExportTraceServiceRequest?}
  DE -- no --> R400b[400]
  DE -- yes --> DR{gateway draining?}
  DR -- yes --> R503[503 + Retry-After]
  DR -- no --> EM{any spans?}
  EM -- no --> OK0[200]
  EM -- yes --> RL{rate-limit tokens for<br/>every key in the request?}
  RL -- no --> R429a[429 + Retry-After<br/>time until tokens refill, ≥ 1s]
  RL -- yes --> Q{TryPut into ingest queue}
  Q -- full --> C1[return the tokens] --> R429b[429 + Retry-After:<br/>pipeline.retry_after]
  Q -- closed --> C2[return the tokens] --> R503
  Q -- queued --> OK[200 ExportTraceServiceResponse]
```

Error bodies are `google.rpc.Status`, encoded like the request (protobuf or JSON), as the
OTLP specification requires. Every outcome increments
`tollgate_receiver_requests_total{transport="http",outcome}`.

## Admission: OTLP/gRPC

The same admission stage, with gRPC status codes. Authentication runs in the server's tap
handle, before the request message is even read.

```mermaid
flowchart TD
  A[new stream] --> H{health check method?}
  H -- yes --> HS[grpc.health.v1: no auth]
  H -- no --> AU{valid bearer token<br/>in authorization metadata?}
  AU -- no --> U[UNAUTHENTICATED<br/>message never read]
  AU -- yes --> SZ{decompressed message<br/>≤ max_request_bytes?}
  SZ -- no --> RE0[RESOURCE_EXHAUSTED without RetryInfo<br/>= not retryable]
  SZ -- yes --> EX[TraceService/Export]
  EX --> DR{draining?}
  DR -- yes --> UN[UNAVAILABLE + RetryInfo]
  DR -- no --> RL{rate-limit tokens?}
  RL -- no --> RE1[RESOURCE_EXHAUSTED + RetryInfo]
  RL -- yes --> Q{TryPut}
  Q -- full --> RE2[return tokens,<br/>RESOURCE_EXHAUSTED + RetryInfo]
  Q -- closed --> UN
  Q -- queued --> OK[OK]
```

Under the OTLP specification, `RESOURCE_EXHAUSTED` is retryable only when the server attaches
`RetryInfo`. Tollgate attaches it for overload, and leaves it off for oversized messages
because retrying those cannot succeed.

## Redaction

Runs in the pipeline workers on every request, before anything is buffered, batched,
exported or written to disk. It visits resource, scope, span, event and link attributes,
plus span names, event names and status messages.

```mermaid
flowchart TD
  KV[attribute key = value] --> KR{key matches a rule?<br/>exact key, key_pattern,<br/>GenAI key, GenAI key_pattern}
  KR -- "drop" --> DROP[attribute removed]
  KR -- "hash" --> HASH["value = hmac-sha256:‹32 hex›<br/>keyed with hash_key_env"]
  KR -- "redact" --> RED["value = [REDACTED]"]
  KR -- "GenAI rule" --> GA{genai.action}
  GA -- drop --> DROP
  GA -- redact --> RED
  GA -- truncate --> TR["scan strings first, then cut to max_length<br/>+ …[truncated]; bytes → [REDACTED]"]
  KR -- no rule --> T{value type}
  T -- string --> SC[value detectors]
  T -- "array or kvlist" --> D{depth + 1 > max_depth?}
  D -- yes --> DEEP["[REDACTED:too_deep]"]
  D -- no --> REC[recurse: kvlist entries go through<br/>the key rules again]
  T -- "bool, int, double, bytes" --> KEEP[unchanged]
  SC --> B1[bearer token] --> B2[JWT] --> B3[email] --> B4["card number:<br/>digit groups, IIN prefix, length, Luhn"] --> B5[custom patterns]
  B5 --> OUT["each match → [REDACTED:‹detector›]"]
```

Detector order matters: a bearer token that contains a JWT is masked as one bearer token.
Every action increments `tollgate_redactions_total{rule,action}`.

## Tail-sampling decision

Each span goes to one shard, chosen by a hash of its trace ID, so every span of a trace meets
the same buffer and decision cache. On arrival:

```mermaid
flowchart TD
  A[span arrives at its shard] --> C{trace in the<br/>decision cache?}
  C -- "cached keep" --> K[forward to the batcher]
  C -- "cached drop" --> O{ERROR span, slow root<br/>or debug span?}
  O -- yes --> OV["cache becomes keep<br/>sampler_decision_overrides_total{reason} + 1"] --> K
  O -- no --> D[drop the span]
  C -- no --> B[append to the trace's buffer]
  B --> R{this is the root of a trace<br/>that was waiting for its root?}
  R -- yes --> DUE[trace is due now]
  R -- no --> CAP
  DUE --> CAP{shard over its share of<br/>max_traces or max_spans?}
  CAP -- yes --> EV[decide the shard's oldest trace early;<br/>traces waiting for a root go first] --> CAP
  CAP -- no --> WAIT[wait for the next tick]
```

On every tick (`tick_interval`), each shard checks its oldest traces:

```mermaid
flowchart TD
  TK[tick] --> W1{first span at least<br/>decision_wait ago?}
  W1 -- no --> STAY[keep buffering]
  W1 -- yes --> HR{root seen, or<br/>max_decision_wait = decision_wait?}
  HR -- yes --> DUE[trace is due]
  HR -- no --> AW[move to the awaiting-root list<br/>sampler_awaiting_root_traces + 1]
  AW --> W2{first span at least<br/>max_decision_wait ago?}
  W2 -- no --> STAY2[wait for the root or the next tick]
  W2 -- yes --> DUE
```

When a trace is due (or evicted, or at shutdown), the sampler evaluates the whole trace once. The first policy that matches gives the reason; the
floor policy always sees the trace so its counts stay correct.

```mermaid
flowchart TD
  T[trace due] --> E{keep_errors and<br/>any span status ERROR?}
  E -- yes --> RE[reason = error]
  E -- no --> L
  RE --> L{latency.enabled?}
  L -- yes --> L1{root slower than threshold,<br/>or slower than the service's rolling pN<br/>once min_samples are seen?}
  L1 --> L2[record the root duration in the window<br/>only for a true root span]
  L2 --> L3{slow and no reason yet?}
  L3 -- yes --> RL[reason = latency]
  L3 -- no --> DB
  L -- no --> DB
  RL --> DB{no reason yet and a span or resource<br/>has a debug attribute?}
  DB -- yes --> RD[reason = debug]
  DB -- no --> P{no reason yet and<br/>splitmix64 of trace_id < p × 2^64?<br/>p = service_probability or probability}
  RD --> F
  P -- yes --> RP[reason = probabilistic]
  P -- no --> F
  RP --> F{floor.enabled?}
  F -- yes --> F1[floor policy sees the trace;<br/>reason = floor if it wants it and no reason yet]
  F -- no --> DEC
  F1 --> DEC{reason set?}
  DEC -- yes --> K[keep: spans to the batcher]
  DEC -- no --> X[drop]
  K --> C[decision cache: trace_id → keep, for decision_cache_ttl]
  X --> C
```

Late spans of a decided trace look up the decision cache and follow it immediately, except
that a late span which would keep the trace overrides a cached drop (first diagram). Spans
dropped before the override are not recovered. The root span is the span without a parent;
if it has not arrived by the time the trace is decided, the longest span stands in for the
latency check, but its duration is not recorded in the window.

## Floor policy

Guarantees at least `min_spans_per_minute` kept candidate spans (SERVER and CONSUMER by
default) for every (service, minute), spread across the minute rather than front-loaded.
The algorithm is explained in [SAMPLING.md](SAMPLING.md#the-causeway-floor-policy).

```mermaid
flowchart TD
  S[trace arrives at the floor] --> SW[once per minute: close buckets older than 2 minutes,<br/>fold their counts into the per-service EWMA]
  SW --> CA{any candidate spans?<br/>kind in span_kinds}
  CA -- no --> NO[floor does not need it]
  CA -- yes --> AK{already kept by<br/>another policy?}
  AK -- yes --> CNT
  AK -- no --> LOOP[for each candidate: bucket = service + minute of its start time]
  LOOP --> FULL{bucket table full,<br/>or bucket already has min kept?}
  FULL -- yes --> NEXT[next candidate]
  FULL -- no --> PACE{"kept < round(min × progress<br/>through the minute)?"}
  PACE -- yes --> WANT[want the trace]
  PACE -- no --> EST{traffic estimate<br/>for this service?}
  EST -- no --> WANT
  EST -- yes --> RND{"random < (min − kept) /<br/>estimated remaining candidates?"}
  RND -- yes --> WANT
  RND -- no --> NEXT
  NEXT --> LOOP
  WANT --> CNT[every candidate's bucket: seen + 1,<br/>and kept + 1 if the trace is kept]
  CNT --> RET[report want]
```

## Batching

One goroutine owns the batch buffer; flushes happen on whichever limit is reached first.

```mermaid
stateDiagram-v2
  [*] --> Empty
  Empty --> Filling: kept spans arrive (start max_wait timer)
  Filling --> Filling: more spans
  Filling --> Flushing: span count reaches max_spans
  Filling --> Flushing: next span would pass max_bytes
  Filling --> Flushing: max_wait timer fires
  Flushing --> Empty: regroup into ResourceSpans/ScopeSpans,<br/>submit to every exporter (waits while a block-policy queue is full)
  Filling --> Closed: shutdown (final flush)
  Empty --> Closed: shutdown
  Closed --> [*]
```

## Export and retry

Each exporter has its own queue and workers. Every batch ends in exactly one place: exported,
on disk, or counted as failed with a reason.

```mermaid
stateDiagram-v2
  [*] --> Queued: batch submitted, queue has room
  [*] --> WaitingForRoom: queue full, queue_full_policy block
  WaitingForRoom --> Queued: room frees up
  [*] --> Spilled: queue full, policy drop, disk queue on
  [*] --> Failed: queue full, policy drop, no disk queue<br/>(reason queue_full)
  Queued --> Spilled: disk queue on and backend unhealthy
  Queued --> Sending
  Sending --> Exported: 2xx or OK, backend marked healthy
  Sending --> Failed: permanent error (other 4xx/5xx, INVALID_ARGUMENT, ...)
  Sending --> Backoff: retryable error (429, 502, 503, 504, network,<br/>UNAVAILABLE, RESOURCE_EXHAUSTED with RetryInfo, ...)
  Backoff --> Sending: wait = server delay (capped at 5 min)<br/>or exponential backoff with jitter
  Sending --> GiveUp: retryable error but retry disabled
  Backoff --> GiveUp: elapsed + wait > max_elapsed_time
  Backoff --> Spilled: disk queue on and backend marked unhealthy meanwhile
  Sending --> GiveUp: shutdown deadline (hard context cancelled)
  Backoff --> GiveUp: shutdown deadline
  GiveUp --> Spilled: disk queue on
  GiveUp --> Failed: no disk queue
  Spilled --> Exported: replayer succeeds later
  Exported --> [*]
  Failed --> [*]: exporter_spans_failed_total{reason}
```

Retryable errors mark the backend unhealthy (`tollgate_exporter_healthy = 0`). With a disk
queue that is the signal to stop holding batches in memory: new batches go straight to
disk, and the replayer acts as the health probe.

## Disk queue segment lifecycle

One file per batch. A batch is deleted only after the backend accepted it, so delivery is
at-least-once.

```mermaid
stateDiagram-v2
  [*] --> Rejected: total bytes would pass max_bytes
  Rejected --> [*]: diskqueue_dropped_total{reason="full"}
  [*] --> Temp: create batch-*.tmp (0600)
  Temp --> Synced: write, fsync
  Temp --> Removed: write or fsync error
  Synced --> Queued: rename to 000…042.pb
  Temp --> Removed: crash, then next start deletes *.tmp
  Queued --> Replaying: replayer picks the oldest file
  Replaying --> Deleted: backend accepted the batch
  Replaying --> Queued: retryable failure, back off (up to 30s or the server delay)
  Replaying --> Dropped: unreadable, corrupt, or permanent error
  Deleted --> [*]
  Dropped --> [*]: diskqueue_dropped_total{reason}
  Removed --> [*]
```

Queued files survive restarts: `OpenDiskQueue` lists them in name order and the replayer
resumes where the previous process stopped.

## Hot reload

```mermaid
sequenceDiagram
  autonumber
  participant Op as Operator or ConfigMap
  participant FS as Config directory
  participant W as Watcher
  participant App as app.Reload
  participant P as Redactor, limiter, sampler

  Op->>FS: write, rename or symlink swap
  FS-->>W: fsnotify event (directory watch)
  W->>W: debounce 250 ms (reset on every event)
  W->>FS: read file (≤ 1 MiB)
  alt content hash unchanged
    W->>W: ignore
  else changed
    W->>W: parse strictly and validate
    alt invalid
      W->>W: log error, config_reloads_total{result="failure"},<br/>keep the running config
    else valid
      W->>App: Reload(cfg)
      App->>P: redactor.Update (compile rules, swap atomically)
      App->>P: limiter.Update (new rates, keep token levels)
      App->>P: sampler.Update (policies, caps, tick_interval at once)
      App->>App: compare restart-only sections, warn if changed
      App-->>W: ok
      W->>W: config_reloads_total{result="success"}
    end
  end
```

Live sections: `rate_limit`, `redaction`, `sampling` (except `sampling.shards`). Everything
else (listeners, auth, pipeline, batch, exporters, log, `shutdown_timeout`, `sampling.shards`)
is logged as "requires a restart".

## Change and release

How a change reaches production. Phases, CI jobs and the release checklist are in
[SDLC.md](SDLC.md).

```mermaid
sequenceDiagram
  autonumber
  actor Dev as Contributor
  participant GH as GitHub
  participant CI as CI workflows
  actor Rev as Code owner
  participant Reg as Image registry

  Dev->>GH: issue with acceptance criteria
  Dev->>Dev: branch feat/… or fix/…, code + tests,<br/>make lint test
  Dev->>GH: pull request (template checklist)
  GH->>CI: lint, race tests, fuzz, bench, govulncheck,<br/>container build + Trivy,<br/>CodeQL and dependency review once the repo is public
  CI-->>GH: status checks
  GH->>Rev: review request (CODEOWNERS)
  Rev-->>GH: approve or request changes
  Dev->>GH: squash merge when green and approved
  Dev->>GH: tag vX.Y.Z, CHANGELOG section
  Dev->>Reg: make docker VERSION=vX.Y.Z, push
  Dev->>Dev: tollgate -validate on the prod config, canary rollout,<br/>watch rejected and failed span metrics
```
