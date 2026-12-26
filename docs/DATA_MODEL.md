# Data model

Tollgate has no database. Its "data model" is three things, each shown below as an
entity-relationship diagram:

1. [The OTLP trace model](#1-otlp-trace-model) it receives, rewrites and exports.
2. [Its runtime entities](#2-runtime-entities): what it keeps in memory (and on disk) while a
   span travels through the pipeline, and how each one is bounded.
3. [The configuration schema](#3-configuration-schema) that drives everything else.

Diagram notation (crow's foot): `||` exactly one, `o|` zero or one, `|{` one or more,
`o{` zero or more.

## 1. OTLP trace model

What arrives on `/v1/traces` or `TraceService/Export`, and what leaves through the exporters.
The comments say what Tollgate reads or changes in each field.

```mermaid
erDiagram
  EXPORT_TRACE_SERVICE_REQUEST ||--o{ RESOURCE_SPANS : "resource_spans"
  RESOURCE_SPANS ||--o| RESOURCE : "resource"
  RESOURCE_SPANS ||--o{ SCOPE_SPANS : "scope_spans"
  SCOPE_SPANS ||--o| INSTRUMENTATION_SCOPE : "scope"
  SCOPE_SPANS ||--o{ SPAN : "spans"
  SPAN ||--o| STATUS : "status"
  SPAN ||--o{ SPAN_EVENT : "events"
  SPAN ||--o{ SPAN_LINK : "links"
  RESOURCE ||--o{ KEY_VALUE : "attributes"
  INSTRUMENTATION_SCOPE ||--o{ KEY_VALUE : "attributes"
  SPAN ||--o{ KEY_VALUE : "attributes"
  SPAN_EVENT ||--o{ KEY_VALUE : "attributes"
  SPAN_LINK ||--o{ KEY_VALUE : "attributes"
  KEY_VALUE ||--|| ANY_VALUE : "value"
  ANY_VALUE ||--o{ ANY_VALUE : "array or kvlist children"

  RESOURCE_SPANS {
    string schema_url
  }
  RESOURCE {
    string service_name "attribute service.name: rate-limit key, latency and floor key"
  }
  SCOPE_SPANS {
    string schema_url
  }
  INSTRUMENTATION_SCOPE {
    string name
    string version
  }
  SPAN {
    bytes trace_id PK "16 bytes: groups spans into traces, hashed for sampling"
    bytes span_id PK "8 bytes"
    bytes parent_span_id "empty means root span"
    string name "masked by value detectors"
    enum kind "SERVER and CONSUMER are floor candidates"
    uint64 start_time_unix_nano "floor minute and progress"
    uint64 end_time_unix_nano "root duration for the latency policy"
    string trace_state
  }
  STATUS {
    enum code "ERROR keeps the whole trace"
    string message "masked by value detectors"
  }
  SPAN_EVENT {
    string name "masked by value detectors"
    uint64 time_unix_nano
  }
  SPAN_LINK {
    bytes trace_id
    bytes span_id
  }
  KEY_VALUE {
    string key "matched by key rules and GenAI rules"
  }
  ANY_VALUE {
    oneof value "string, bool, int, double, bytes, array, kvlist"
  }
```

How redaction treats each part (details in [WORKFLOWS.md](WORKFLOWS.md#redaction)):

| Part | Treatment |
|---|---|
| `KeyValue` whose key matches a rule | `drop`, `hash` (HMAC-SHA256), `redact`, or the GenAI action |
| String values anywhere (attributes, nested arrays and kvlists) | value detectors: bearer token, JWT, email, card number, custom patterns |
| Span name, event name, status message | value detectors |
| Nesting deeper than `redaction.max_depth` | replaced with `[REDACTED:too_deep]` |
| `bytes` values | only key rules apply (detectors scan text, not binary) |

## 2. Runtime entities

Everything Tollgate holds while a span moves from receiver to backend. A span spends its
life in this order: **ingest request → flattened span → trace entry → batch → export item →
(disk segment)**.

```mermaid
erDiagram
  TENANT ||--|{ TOKEN_DIGEST : "authenticated by"
  TENANT ||--o{ INGEST_REQUEST : "submits"
  TENANT |o--o| RATE_BUCKET : "limited by, when key is tenant"
  SERVICE |o--o| RATE_BUCKET : "limited by, when key is service"
  INGEST_REQUEST ||--|{ FLAT_SPAN : "flattened into"
  FLAT_SPAN }o--|| RESOURCE_REF : "shares"
  FLAT_SPAN }o--|| SCOPE_REF : "shares"
  RESOURCE_REF }o--|| SERVICE : "service.name"
  SAMPLER_SHARD ||--o{ TRACE_ENTRY : "owns, by trace_id hash"
  SAMPLER_SHARD ||--o{ DECISION_CACHE_ENTRY : "owns, by trace_id hash"
  TRACE_ENTRY ||--|{ FLAT_SPAN : "buffers until decided"
  TRACE_ENTRY ||--|| DECISION_CACHE_ENTRY : "decision remembered as"
  SERVICE ||--o| LATENCY_WINDOW : "root durations"
  SERVICE ||--o{ FLOOR_BUCKET : "one per minute"
  SERVICE ||--o| SERVICE_ESTIMATE : "candidates per minute"
  BATCH ||--|{ FLAT_SPAN : "groups kept spans"
  BATCH ||--|{ EXPORT_ITEM : "fanned out, one per exporter"
  EXPORTER ||--o{ EXPORT_ITEM : "queues"
  EXPORT_ITEM ||--o| DISK_SEGMENT : "spilled as"
  EXPORTER ||--o{ DISK_SEGMENT : "owns directory"

  TENANT {
    string name PK "auth.tokens[].tenant, or default"
  }
  TOKEN_DIGEST {
    bytes sha256 PK "plaintext token never stored"
    string tenant FK
  }
  RATE_BUCKET {
    string key PK "tenant name or service.name"
    float rate "spans per second"
    int burst
    float tokens "current level"
  }
  INGEST_REQUEST {
    string tenant FK
    int span_count "admission and queue accounting"
    time received
  }
  SERVICE {
    string name PK "service.name, max 256 bytes, or unknown_service"
  }
  RESOURCE_REF {
    string service FK
    string schema_url
  }
  SCOPE_REF {
    string schema_url
  }
  FLAT_SPAN {
    bytes trace_id FK
    pointer span "the redacted OTLP span"
  }
  SAMPLER_SHARD {
    int index PK "0 to sampling.shards - 1"
    int max_traces "share of sampling.max_traces"
    int max_spans "share of sampling.max_spans"
    int span_count
  }
  TRACE_ENTRY {
    bytes trace_id PK
    time first_seen "due at first_seen + decision_wait"
    bool has_root "if false when due, waits up to max_decision_wait"
    bool awaiting_root "on the shard's awaiting-root list"
  }
  DECISION_CACHE_ENTRY {
    bytes trace_id PK
    bool keep "a late error, slow root or debug span can flip drop to keep"
    time expires "now + decision_cache_ttl"
  }
  LATENCY_WINDOW {
    string service PK
    durations ring "last window_size root durations"
    duration cached_percentile "recomputed every window_size/10"
  }
  FLOOR_BUCKET {
    string service PK
    int minute PK "unix minute of the span start"
    int seen "candidate spans"
    int kept "kept candidate spans"
  }
  SERVICE_ESTIMATE {
    string service PK
    float ewma "candidates per minute, alpha 0.5"
  }
  BATCH {
    int spans "up to batch.max_spans"
    int approx_bytes "up to batch.max_bytes"
    string trigger "max_spans, max_bytes, max_wait or shutdown"
  }
  EXPORTER {
    string name PK
    string type "otlphttp or otlpgrpc"
    string queue_full_policy "block or drop"
    bool healthy "false after a retryable failure"
  }
  EXPORT_ITEM {
    string exporter FK
    int spans
  }
  DISK_SEGMENT {
    string file PK "20-digit sequence number + .pb"
    int size
    string exporter FK
  }
```

Every entity keyed by client-controlled data is capped, because `service.name` and trace IDs
are chosen by whoever sends the spans:

| Entity | Lives in | Bound | When full |
|---|---|---|---|
| `INGEST_REQUEST` | ingest queue | `pipeline.queue_size` requests and `pipeline.queue_max_spans` spans | retryable 429 / `RESOURCE_EXHAUSTED` |
| `RATE_BUCKET` | rate limiter | `rate_limit.max_keys` | least recently used bucket evicted |
| `SAMPLER_SHARD` | tail sampler | `sampling.shards` (0 = one per CPU, at most 256) | n/a, fixed at startup |
| `TRACE_ENTRY` + its spans | sampler shard | its share of `sampling.max_traces` and `sampling.max_spans`; at most `max_decision_wait` | oldest trace in the shard decided early, awaiting-root traces first |
| `DECISION_CACHE_ENTRY` | sampler shard | its share of `sampling.decision_cache_size`; `decision_cache_ttl` | oldest entry evicted |
| `LATENCY_WINDOW` | latency tracker | `sampling.latency.max_services` | least recently used service evicted |
| `FLOOR_BUCKET` | floor policy | `sampling.floor.max_services` × 3 open minutes | new (service, minute) not tracked |
| `SERVICE_ESTIMATE` | floor policy | `sampling.floor.max_services` | new services not estimated (greedy floor) |
| `BATCH` | batcher | `batch.max_spans`, `batch.max_bytes` | flushed |
| `EXPORT_ITEM` | exporter queue | `exporters[].queue_size` | `block`: `Submit` waits (backpressure); `drop`: spilled or dropped and counted |
| `DISK_SEGMENT` | disk | `exporters[].disk_queue.max_bytes` | batch dropped and counted |
| `TENANT`, `TOKEN_DIGEST`, `EXPORTER` | config | fixed at startup | n/a |

### On-disk layout

The disk queue is the only state that survives a restart. One directory per exporter, one
file per batch, oldest first by file name:

```
<disk_queue.dir>/            mode 0700
├── 00000000000000000041.pb  mode 0600: one ExportTraceServiceRequest, protobuf-encoded
├── 00000000000000000042.pb
└── batch-123456.tmp         a write in progress (removed on start if a crash left it)
```

Files hold data **after** redaction. Their life cycle is drawn in
[WORKFLOWS.md](WORKFLOWS.md#disk-queue-segment-lifecycle).

## 3. Configuration schema

The YAML file, as entities. `live` sections are applied by hot reload; the others need a
restart. Every key and its default are in [`examples/tollgate.yaml`](../examples/tollgate.yaml).

```mermaid
erDiagram
  CONFIG ||--|| RECEIVERS : "receivers"
  CONFIG ||--|| AUTH : "auth"
  CONFIG ||--|| ADMIN : "admin"
  CONFIG ||--|| PIPELINE : "pipeline"
  CONFIG ||--|| RATE_LIMIT : "rate_limit (live)"
  CONFIG ||--|| REDACTION : "redaction (live)"
  CONFIG ||--|| SAMPLING : "sampling (live)"
  CONFIG ||--|| BATCH_CONFIG : "batch"
  CONFIG ||--|{ EXPORTER_CONFIG : "exporters"
  CONFIG ||--|| LOG : "log"
  RECEIVERS ||--|| GRPC_RECEIVER : "grpc"
  RECEIVERS ||--|| HTTP_RECEIVER : "http"
  GRPC_RECEIVER ||--o| TLS_SERVER : "tls"
  HTTP_RECEIVER ||--o| TLS_SERVER : "tls"
  AUTH ||--o{ TOKEN : "tokens"
  RATE_LIMIT ||--o{ RATE_OVERRIDE : "overrides"
  REDACTION ||--o{ ATTRIBUTE_RULE : "attributes"
  REDACTION ||--|| PATTERNS : "patterns"
  PATTERNS ||--o{ CUSTOM_PATTERN : "custom"
  REDACTION ||--|| GENAI : "genai"
  SAMPLING ||--|| LATENCY_POLICY : "latency"
  SAMPLING ||--o{ DEBUG_RULE : "debug_attributes"
  SAMPLING ||--o{ SERVICE_PROBABILITY : "service_probability"
  SAMPLING ||--|| FLOOR_POLICY : "floor"
  EXPORTER_CONFIG ||--|| RETRY : "retry"
  EXPORTER_CONFIG ||--|| DISK_QUEUE : "disk_queue"
  EXPORTER_CONFIG ||--o| TLS_CLIENT : "tls"
  EXPORTER_CONFIG ||--o{ HEADER : "headers, headers_from_env"

  CONFIG {
    duration shutdown_timeout "30s"
  }
  RECEIVERS {
    int max_request_bytes "4 MiB, after decompression"
  }
  GRPC_RECEIVER {
    bool enabled "true"
    string endpoint "127.0.0.1:4317"
    int max_concurrent_streams "256"
  }
  HTTP_RECEIVER {
    bool enabled "true"
    string endpoint "127.0.0.1:4318"
    duration read_header_timeout "10s"
    duration read_timeout "30s"
    duration write_timeout "30s"
    duration idle_timeout "120s"
  }
  TLS_SERVER {
    string cert_file
    string key_file
    string client_ca_file "enables mTLS"
    string min_version "1.2 or 1.3"
  }
  AUTH {
    bool enabled "false"
  }
  TOKEN {
    string tenant PK
    string token_env "exactly one source"
    string token_file "exactly one source"
    string token_sha256 "exactly one source"
  }
  ADMIN {
    string endpoint "127.0.0.1:8888"
    bool pprof "false"
    string auth_token_env
  }
  PIPELINE {
    int queue_size "1024"
    int queue_max_spans "200000"
    int workers "0 means GOMAXPROCS"
    duration retry_after "2s"
    float ready_high_watermark "0.9"
  }
  RATE_LIMIT {
    bool enabled "false"
    string key "tenant or service"
    float spans_per_second "50000"
    int burst "100000"
    int max_keys "10000"
  }
  RATE_OVERRIDE {
    string key PK "tenant or service name"
    float spans_per_second
    int burst
  }
  REDACTION {
    bool enabled "true"
    string hash_key_env "HMAC key, 16+ bytes"
    int max_depth "16"
  }
  ATTRIBUTE_RULE {
    string key "or key_pattern"
    string key_pattern "RE2"
    string action "drop, hash or redact"
  }
  PATTERNS {
    bool email "true"
    bool bearer_token "true"
    bool jwt "true"
    bool credit_card "true"
  }
  CUSTOM_PATTERN {
    string name PK
    string regex "RE2"
  }
  GENAI {
    bool enabled "true"
    strings keys "gen_ai.prompt and others"
    strings key_patterns
    string action "redact, truncate or drop"
    int max_length "256"
  }
  SAMPLING {
    bool enabled "true"
    duration decision_wait "10s"
    duration max_decision_wait "30s, wait for a missing root"
    duration tick_interval "1s"
    int shards "0 means one per CPU, restart only"
    int max_traces "50000"
    int max_spans "200000"
    int decision_cache_size "100000"
    duration decision_cache_ttl "60s"
    bool keep_errors "true"
    float probability "0.1"
  }
  LATENCY_POLICY {
    bool enabled "true"
    float percentile "0.99"
    int window_size "1000"
    int min_samples "100"
    duration threshold "0s means off"
    int max_services "1000"
  }
  DEBUG_RULE {
    string key
    string value "empty matches any value"
  }
  SERVICE_PROBABILITY {
    string service PK
    float probability
  }
  FLOOR_POLICY {
    bool enabled "true"
    int min_spans_per_minute "5"
    strings span_kinds "SERVER, CONSUMER"
    int max_services "10000"
  }
  BATCH_CONFIG {
    int max_spans "8192"
    int max_bytes "3 MiB"
    duration max_wait "1s"
  }
  EXPORTER_CONFIG {
    string name PK
    string type "otlphttp or otlpgrpc"
    string endpoint
    string encoding "proto or json"
    string compression "gzip or none"
    duration timeout "10s"
    int workers "2"
    int queue_size "16"
    string queue_full_policy "block or drop"
  }
  RETRY {
    bool enabled "true"
    duration initial_interval "500ms"
    duration max_interval "10s"
    duration max_elapsed_time "30s"
    float multiplier "2"
    float jitter "0.2"
  }
  DISK_QUEUE {
    bool enabled "false"
    string dir "data/NAME"
    int max_bytes "512 MiB"
    duration replay_interval "1s"
  }
  TLS_CLIENT {
    bool insecure "otlpgrpc plaintext"
    string ca_file
    string cert_file
    string key_file
    string server_name
    bool insecure_skip_verify "false, warns"
  }
  HEADER {
    string name PK "HTTP token, no grpc- prefix"
    string value "or env var name"
  }
  LOG {
    string level "info"
    string format "json"
  }
```

Rules that span several entities, enforced by validation at startup and on every reload:

- At least one receiver and at least one exporter. Exporter names and disk-queue directories
  are unique.
- When `auth.enabled`, every `TOKEN` has a tenant and exactly one token source. A source that
  is empty or missing fails startup.
- Secrets never appear as values: an `Authorization` entry in `headers`, or credentials in an
  exporter URL, are rejected.
- `sampling.tick_interval` ≤ `sampling.decision_wait` ≤ `sampling.max_decision_wait`;
  `sampling.shards` between 0 and 256; `latency.min_samples` ≤ `latency.window_size`.
- `exporters[].queue_full_policy` is `block` or `drop`.
