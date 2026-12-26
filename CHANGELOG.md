# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- OTLP/gRPC (`:4317`) and OTLP/HTTP (`:4318`, protobuf and JSON, gzip) trace receivers.
- Bearer-token authentication mapped to tenants (env, file or SHA-256 token sources).
  Authentication happens before the request body is decoded.
- Request size limits enforced after decompression (gzip-bomb safe).
- Bounded ingest queue (requests and spans), with retryable 429 / `RESOURCE_EXHAUSTED` +
  `Retry-After` / `RetryInfo` when full, and 503 / `UNAVAILABLE` while draining.
- Per-tenant or per-service token-bucket rate limiting with an LRU-capped key table.
- Redaction: attribute key rules (drop, keyed HMAC hash, redact), value detectors (email,
  bearer token, JWT, card numbers validated by IIN + length + Luhn, custom regexes), and GenAI
  prompt/completion handling (redact, truncate, drop).
- Tail sampler: errors, rolling per-service p99 latency, debug attributes, deterministic
  probabilistic sampling; hard memory caps with early decisions; decision cache for late spans.
- Causeway floor policy: a guaranteed minimum of SERVER/CONSUMER spans per (service, minute),
  spread across the minute.
- Batcher (max spans, max bytes, max wait) with fan-out to several exporters.
- OTLP/HTTP and OTLP/gRPC exporters with spec-compliant retry classification, exponential
  backoff with jitter, and server-provided delays.
- Optional crash-safe on-disk queue with background replay and health tracking.
- Admin server: Prometheus `/metrics`, `/healthz`, `/readyz`, opt-in `/debug/pprof`, and
  optional bearer auth.
- Config hot reload (rate limits, redaction, sampling) with validation and rollback.
- Ordered graceful shutdown that drains the pipeline within `shutdown_timeout`.
- TLS and mTLS for receivers, with certificate rotation without restart; TLS options for
  exporters.
- Distroless, non-root container image with base images pinned by digest; demo Docker
  Compose stack.
- CI: lint, race tests with coverage, fuzzing, benchmarks, govulncheck, CodeQL, OpenSSF
  Scorecard, dependency review, container build and Trivy scan.
- Docs: workflow diagrams for every pipeline stage (`docs/WORKFLOWS.md`) and ER diagrams of
  the OTLP model, runtime entities and config schema (`docs/DATA_MODEL.md`).
- `sampling.max_decision_wait` (default 30s): a trace whose root span has not arrived when
  `decision_wait` ends waits for it up to this long, and is decided as soon as it arrives.
  New gauge `tollgate_sampler_awaiting_root_traces`.
- `sampling.shards` (default one per CPU, restart to change): the tail sampler is split by
  trace ID so pipeline workers no longer share one lock. About 1.6× sampler throughput on 8
  logical cores in `BenchmarkTailSamplerAddParallel`.
- `exporters[].queue_full_policy` (`block` default, or `drop`): with `drop`, a full exporter
  queue spills to disk or drops and counts (`reason="queue_full"`) instead of stalling every
  other exporter.
- ADRs 0007–0010: trace-ID routing for replicas, late override and root wait, sampler
  sharding, exporter queue-full policy.

### Fixed

- A late `ERROR` span, slow root or debug span now keeps a trace that was already dropped.
  Before, the cached "drop" discarded it, so an error that arrived after `decision_wait` (or
  after a memory-cap eviction) was lost. New counter
  `tollgate_sampler_decision_overrides_total{reason}`. Spans dropped before the override are
  not recovered.
- Docs no longer say deterministic sampling makes the gateway scale horizontally. Only the
  probabilistic check agrees across replicas; several replicas need a trace-aware load
  balancer that routes by trace ID (ADR 0007).
- Docs no longer say throughput scales with `pipeline.workers` (the sampler lock prevented
  it), and keep the single-goroutine micro-benchmark apart from the load-test rate.
- Documented when CodeQL, dependency review and Scorecard run.
- Existing configurations with `decision_wait` above 30 seconds keep that window
  when `max_decision_wait` is omitted.
- `TestBackendOutageBackpressureAndRecovery` sends until a deadline instead of a fixed number
  of requests. With a fixed count it was timing-dependent and failed intermittently.
- A hot-reloaded `sampling.tick_interval` now applies immediately; it was ignored until restart.
- `exporters[].retry.jitter: 0` is honoured; it was silently replaced by the 0.2 default.
- Exporter header names and values are validated, so a malformed header fails at startup
  instead of making every export fail and retry.
- Endpoint ports must be numeric and within 0–65535.
- Long `service.name` values and backend error messages are truncated without splitting
  UTF-8 characters.
- CI pins `govulncheck` to a fixed version, and `go.mod` pins the patched Go toolchain.
