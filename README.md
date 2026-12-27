![tollgate project preview](docs/branding/github-social-preview.png)

# Tollgate

[![CI](https://github.com/raorupesh/tollgate/actions/workflows/ci.yml/badge.svg)](https://github.com/raorupesh/tollgate/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Go](https://img.shields.io/badge/go-1.27-00ADD8)

[Interactive case study and 90-second demo](https://rupeshwar.com/tollgate/) · [Read the case study on GitHub](portfolio/Tollgate-Case-Study.md)

**An OTLP trace gateway in Go.** Tollgate sits between your services and your trace backend.
It accepts OTLP over gRPC and HTTP, **keeps error and slow traces** (even when the error
arrives after the trace was decided), samples the rest, **removes sensitive data** (including
LLM prompts), and **pushes back instead of falling over** when the backend is overloaded.

```mermaid
flowchart LR
  S[Services<br/>OTel SDKs] -- "OTLP gRPC :4317<br/>OTLP HTTP :4318" --> R
  subgraph Tollgate
    R[Receivers<br/>auth, size limits] --> Q[(Bounded<br/>queue)]
    Q --> X[Redact] --> T[Tail sampler<br/>+ floor policy] --> B[Batcher]
  end
  B --> E1[(Causeway<br/>OTLP/HTTP)]
  B --> E2[(Second backend)]
  R -. "full → 429 + Retry-After" .-> S
```

## Features

| | |
|---|---|
| **Ingest** | OTLP/gRPC and OTLP/HTTP (protobuf and JSON), gzip; size limits enforced *after* decompression; TLS/mTLS |
| **Auth and quotas** | Bearer tokens mapped to tenants (checked before the body is read); per-tenant or per-service token buckets |
| **Backpressure** | Bounded queues end to end. When full, clients get **retryable** 429 + `Retry-After` / `RESOURCE_EXHAUSTED` + `RetryInfo`, per the OTLP spec. Memory never grows unbounded. |
| **Redaction** | Drop, HMAC-hash or redact attributes by key; mask emails, bearer tokens, JWTs and card numbers (IIN + **Luhn** validated); redact or truncate **GenAI prompt/completion** content |
| **Tail sampling** | Keep every error trace, traces slower than the service's rolling **p99**, and debug-flagged traces; deterministic probabilistic sampling for the rest; waits longer for a missing root span; a **late error or slow root overrides an earlier drop**; hard memory caps; sharded by trace ID so workers do not share one lock |
| **Causeway floor policy** | Guarantees ≥ N SERVER/CONSUMER spans per service per minute, spread across the minute, so RCA signals survive aggressive sampling |
| **Export** | OTLP/HTTP and OTLP/gRPC with spec-correct retry classification, exponential backoff + jitter, optional **crash-safe disk queue** with replay; per-exporter `queue_full_policy` so a slow backend need not stall the others |
| **Operations** | Prometheus metrics, `/healthz`, `/readyz`, opt-in pprof, config **hot reload**, ordered graceful shutdown |

## Quick start

```sh
# Build and run against the example config (listens on 127.0.0.1).
# Its exporter points at http://localhost:4319/v1/traces: change the endpoint to your
# backend, or use the Docker demo below, which includes one.
go build -o bin/tollgate ./cmd/tollgate
./bin/tollgate -config examples/tollgate.yaml

# Send traces with any OTel SDK, or with telemetrygen:
go install github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen@latest
telemetrygen traces --otlp-insecure --otlp-endpoint 127.0.0.1:4317 --traces 100 --rate 0
curl -s 127.0.0.1:8888/metrics | grep tollgate_receiver_spans_accepted_total
```

Demo stack with Docker (Tollgate + a stand-in backend + Prometheus + optional load):

```sh
export TOLLGATE_DEMO_TOKEN=$(openssl rand -hex 24) TOLLGATE_ADMIN_TOKEN=$(openssl rand -hex 24)
docker compose -f deploy/docker-compose.yaml up --build                     # stack
docker compose -f deploy/docker-compose.yaml --profile load up loadgen      # 500 traces/s
```

The image's built-in config is the loopback-only reference config, so a bare `docker run`
is not reachable from outside the container. Mount your own config that binds `0.0.0.0` with
`auth.enabled: true`, as [`deploy/tollgate.docker.yaml`](deploy/tollgate.docker.yaml) does.

## Configuration

One YAML file; secrets are referenced by env var or file, never inlined. Unknown keys are
rejected, and `tollgate -validate` checks a file without starting the gateway. Sampling,
redaction and rate limits reload live when the file changes.

```yaml
auth:
  enabled: true
  tokens: [{tenant: checkout, token_env: TOLLGATE_TOKEN_CHECKOUT}]
sampling:
  probability: 0.05            # errors, slow and debug traces are always kept
  floor: {min_spans_per_minute: 5}
exporters:
  - name: causeway
    endpoint: http://causeway:4318/v1/traces
    disk_queue: {enabled: true}
```

See the fully commented [`examples/tollgate.yaml`](examples/tollgate.yaml) and
[docs/CONFIGURATION.md](docs/CONFIGURATION.md).

## Verified behaviour

Every requirement maps to a test ([traceability matrix](docs/SDLC.md#requirements-traceability)).
Highlights:

- **Every error trace is kept at every sampling rate** (p = 0 … 1): `TestErrorTracesAlwaysKept`.
- **A late error or slow root still keeps its trace** after the rest was dropped
  (`TestLateErrorOverridesDrop`, `TestLateSlowRootOverridesDrop`, `TestEvictedTraceLateErrorIsKept`).
  Spans dropped before the override cannot be recovered, so such a trace is partial; see
  [the limits](docs/SAMPLING.md#limits).
- **No test PII string survives redaction** in names, attributes, events, links, nested values
  or status messages: `TestNoPIISurvivesRedaction`, plus the `FuzzRedact` property fuzzer.
- **Backend down:** clients get 429 + `Retry-After` with the queue held at its bound, and
  traffic recovers on its own (`TestBackendOutageBackpressureAndRecovery`). With a disk queue,
  data is buffered and replayed instead (`TestBackendOutageDiskQueue`).
- **A trace that never ends** cannot exhaust memory: `TestTraceThatNeverEnds`.
- **One slow backend does not stall the others** with `queue_full_policy: drop`
  (`TestQueueFullPolicyIsolatesExporters`).
- End-to-end tests run the real gateway over both transports with `goleak`; CI runs everything
  under `-race`.

Performance (laptop, see [docs/BENCHMARKS.md](docs/BENCHMARKS.md)). These are different
measurements; do not compare them directly:

- **Micro-benchmark, one goroutine, no network:** ~89k spans/s through
  decode → redact → regroup → encode. A profiling pass cut hot-path allocations by **45%**.
- **Tail sampler, 8 goroutines:** sharding by trace ID raised throughput about **1.6×** over
  a single lock (~187k → ~307k spans/s).
- **Real-binary load test:** 68,316 spans in 20 s (~3.4k spans/s) with zero rejections at a
  41 MB working set. The load generator on the same laptop set that rate, so it is not the
  gateway's limit. Per-core gateway throughput has not been measured yet.

## Documentation

| Doc | |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | components, data flow, backpressure, sampling state machine, shutdown, memory bounds |
| [Workflows](docs/WORKFLOWS.md) | step-by-step diagrams: startup, admission, redaction, sampling, floor, export/retry, disk queue, hot reload, release |
| [Data model](docs/DATA_MODEL.md) | ER diagrams: OTLP model, runtime entities and their bounds, configuration schema |
| [Sampling approach](docs/SAMPLING.md) | policies, the floor algorithm, the accuracy experiment |
| [Threat model](docs/THREAT_MODEL.md) | STRIDE per trust boundary, controls mapped to code and tests |
| [Operations](docs/OPERATIONS.md) | metrics, alerts, runbooks, capacity, hardening checklist |
| [Configuration](docs/CONFIGURATION.md) | rules, secrets, hot reload |
| [Benchmarks](docs/BENCHMARKS.md) | method and results, optimisation case study |
| [SDLC](docs/SDLC.md) | workflow, CI/CD, testing strategy, release, traceability |
| [ADRs](docs/adr/) | design decisions and trade-offs |

## Why not just use the OpenTelemetry Collector?

**For production, use the Collector.** Its contrib distribution already has tail-sampling,
redaction and memory-limiting processors, a large community, and years of hardening.

Tollgate exists for two reasons:

1. **To understand how such a pipeline works inside:** bounded queues, retry semantics,
   memory caps, graceful drain, and where backpressure really comes from.
2. **To test a Causeway-specific sampling policy** (the per-service floor) and measure its
   effect on root-cause accuracy ([experiment design](docs/SAMPLING.md#experiment-does-sampling-hurt-root-cause-accuracy)).

A natural next step is to port the floor policy to a custom Collector processor (built with
`ocb`).

## Project status

Core gateway: complete and tested on a single replica. Open items: per-core throughput numbers
on dedicated hardware, the sampling-vs-accuracy experiment against Causeway (not run), routing
spans by trace ID across replicas (today that needs a trace-aware load balancer in front; see
[Operations](docs/OPERATIONS.md#running-several-replicas)), a Helm chart, and a Collector
processor port. See [GitHub Actions](https://github.com/raorupesh/tollgate/actions)
for current check results and [CHANGELOG.md](CHANGELOG.md) for changes.

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md). Please report vulnerabilities privately, as described
in [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)

## Project guide

[Business requirements](ENGINEERING.md#business-requirements) · [Architecture](ENGINEERING.md#architecture) · [SDLC](ENGINEERING.md#software-development-lifecycle) · [Future enhancements](ENGINEERING.md#future-enhancements)

The [MIT license](LICENSE) covers original contributions by Rupeshwar Rao. Other contributors retain their rights. Third-party code, course materials, datasets, media and dependencies remain subject to their respective terms.
