# Threat model

Method: STRIDE over the data flows below. Each control names the code that implements it and
the test that proves it. Reviewed whenever a new input, listener or storage location is added.

## Assets

| Asset | Why it matters |
|---|---|
| Span data in flight | May contain PII, credentials and LLM prompts/completions |
| Bearer tokens (ingest, admin) | Grant the right to write data, or to read metrics and profiles |
| HMAC key for hashing | Lets whoever holds it link hashed identifiers |
| Disk queue files | Persisted span data (post-redaction) |
| Gateway availability | Every service's telemetry depends on it |

## Trust boundaries and data flows

```mermaid
flowchart LR
  subgraph Untrusted["Untrusted: any network client"]
    C[OTLP clients]
  end
  subgraph Operator["Trusted: operator"]
    F[Config file + env/secret files]
    M[Prometheus / admin users]
  end
  subgraph GW["Tollgate process"]
    R[Receivers] --> P[Pipeline]
    P --> E[Exporters]
    P -.-> D[(Disk queue)]
    A[Admin server]
  end
  subgraph Downstream["Semi-trusted: backends"]
    B[(Trace backends)]
  end
  C -- "TB1: OTLP gRPC/HTTP" --> R
  F -- "TB2: config, secrets" --> GW
  M -- "TB3: /metrics, pprof" --> A
  E -- "TB4: OTLP" --> B
  D -- "TB5: local disk" --- GW
```

## STRIDE analysis

### TB1: OTLP clients → receivers (highest risk: internet-facing input)

| Threat | Control | Code | Test |
|---|---|---|---|
| **S**poofing: client impersonates a tenant | Bearer tokens mapped to tenants. Only SHA-256 digests are kept in memory. Unknown or missing tokens are rejected **before the body is read** (HTTP) or before the stream is accepted (gRPC `InTapHandle`). Optional mTLS. | `auth/auth.go`, `receiver/grpc.go` (`tap`), `receiver/http.go` | `auth_test.go`, `TestHTTPRejections`, `TestGRPCAuthAndAccept`, `TestTLSAndMutualTLS` |
| **S**poofing: token sniffed in transit | TLS 1.2+ (1.3 configurable) on both receivers. A startup warning is logged if receivers are exposed without TLS. | `tlsutil`, `app.warnInsecure` | `TestTLSAndMutualTLS` |
| **T**ampering: crafted protobuf/JSON crashes the parser | Protobuf recursion limit (100), strict JSON ID validation, ID length caps, panic recovery in both transports and in each pipeline worker | `receiver/http.go`, `otlpjson`, `pipeline/workers.go` | `FuzzDecodeOTLPJSON`, `TestUnmarshalErrors` |
| **D**oS: huge or compressed bodies (zip bomb) | Compressed limit (`MaxBytesReader`) **and** decompressed limit (`LimitReader`). gRPC enforces `MaxRecvMsgSize` on the decompressed message. | `receiver/http.go`, `receiver/grpc.go` | `TestHTTPRejections/zip bomb`, `TestGRPCMessageTooLarge` |
| **D**oS: slowloris / connection exhaustion | `ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`, `IdleTimeout`, `MaxHeaderBytes`; gRPC keepalive enforcement, `MaxConcurrentStreams`, connection timeout | `receiver/*.go` | config validation rejects zero timeouts |
| **D**oS: request flood | Per-tenant or per-service token buckets; bounded queue with retryable 429 and Retry-After; readiness drops above the watermark | `pipeline/ratelimit.go`, `pipeline/queue.go` | `TestHTTPRateLimitReturns429`, `TestBackendOutageBackpressureAndRecovery` |
| **D**oS: memory growth from client-chosen keys (`service.name`, trace IDs) | Every map keyed by client data is capped: rate-limit keys (LRU), latency windows (LRU), floor buckets (cap), sampler buffer (`max_spans`/`max_traces`, including traces held waiting for a root that never comes), decision cache (FIFO). Service names are truncated to 256 bytes. | `pipeline/*` | `TestRateLimiterOversizedRequestAndCaps`, `TestFloorBucketCap`, `TestMemoryCapEvictsOldest`, `TestTraceThatNeverEnds`, `TestRootlessWaitRespectsMemoryCaps` |
| **D**oS: metric cardinality explosion | No metric label is derived from span content. The tenant label is limited to configured tenants plus `other`. | `telemetry/metrics.go`, `receiver/admission.go` | review rule in CONTRIBUTING |
| **I**nformation disclosure: PII or secrets forwarded to backends | Redaction runs before sampling, batching, export and disk: key rules, value detectors (email, bearer, JWT, Luhn-validated cards), GenAI content redacted by default, nested values depth-limited (deeper values are replaced) | `pipeline/redact.go`, `pipeline/creditcard.go` | `TestNoPIISurvivesRedaction`, `FuzzRedact`, `TestTruncateDoesNotLeakPartialEmail`, e2e `TestEndToEndBothTransports` |
| **E**levation: tenant A consumes tenant B's quota | Buckets are keyed by the authenticated tenant (`key: tenant`) | `receiver/admission.go` | `TestRateLimiterAdmitsAndRejects` |

**Known limitation:** with `rate_limit.key: service`, a client can rotate `service.name`
values to get fresh buckets. Use `key: tenant` with authentication for abuse resistance.

### TB2: configuration and secrets

| Threat | Control |
|---|---|
| Secrets committed with config | Tokens, HMAC key and exporter auth headers are referenced only by env var or file (`token_env`, `token_file`, `token_sha256`, `hash_key_env`, `headers_from_env`). Validation **rejects** an `Authorization` header in plain `headers` and credentials embedded in exporter URLs. |
| Missing secret silently disables auth | A referenced env var or file that is empty or missing is a **startup error**. |
| Typos silently weaken config | Unknown YAML keys are rejected, and every field is range-checked. A hot reload with an invalid file is rejected and the old config is kept. |
| Oversized config file | Capped at 1 MiB. |
| Header injection towards backends | Exporter header names must be HTTP tokens and values (including those read from env vars) must not contain control characters. |

### TB3: admin endpoint

| Threat | Control |
|---|---|
| Profile or metric scraping by unauthorised users | Binds to `127.0.0.1` by default. pprof is **off** by default. Optional bearer token (constant-time comparison of SHA-256 digests) protects `/metrics` and `/debug/*`, while `/healthz` and `/readyz` stay open for probes. Startup warns when admin is exposed without a token. |

### TB4: exporters → backends

| Threat | Control |
|---|---|
| Data sent to the wrong host via redirect | HTTP redirects are **never** followed (`TestRedirectsAreNotFollowed`). |
| MITM towards the backend | TLS 1.2+ with a custom CA and client certificates. `insecure_skip_verify` needs an explicit opt-in and logs a warning. |
| Hostile backend stalls workers | Server-provided retry delays are capped at 5 minutes, and responses are read through a 64 KiB limit. |

### TB5: disk queue

| Threat | Control |
|---|---|
| Other local users read persisted spans | Directory `0700`, files `0600`; only post-redaction data is written. |
| Torn writes or corrupt files crash replay | Atomic temp-file + fsync + rename. Torn temp files are removed at start, and corrupt batches are dropped and counted (`diskqueue_dropped_total{reason="corrupt"}`). |
| Disk exhaustion | `max_bytes` cap; overflow is dropped and counted. |

## Supply chain

- Dependencies are pinned in `go.sum`; `go mod verify` runs in the image build. `govulncheck`
  runs in CI, and Dependabot handles updates weekly.
- GitHub Actions are pinned to full commit SHAs, workflows default to `contents: read`, and
  checkouts do not persist credentials.
- The container is built `CGO_ENABLED=0` with `-trimpath` on a distroless `static` base,
  runs as non-root (65532), uses base images pinned by digest, and is scanned by Trivy.
  The compose file runs it `read_only` with all capabilities dropped and `no-new-privileges`.
- The public repository runs `gosec` via golangci-lint, CodeQL and OpenSSF Scorecard
  on pushes to main. Dependency review runs on pull requests.

## Residual risks

| Risk | Rationale / mitigation |
|---|---|
| Redaction is pattern-based and cannot catch every form of PII (names, addresses, free text) | Use key rules for known-sensitive attributes and custom patterns; GenAI content is redacted wholesale by default. |
| Value detectors scan text, not binary `bytes` attribute values | Key rules still apply to `bytes` values; add a `drop` or `redact` rule for any binary attribute that may carry sensitive data. |
| Accepted-but-unexported data is lost on crash (memory queue) | Same contract as the Collector's in-memory queue. Enable the disk queue to narrow the window. |
| At-least-once replay can duplicate batches | Trace backends tolerate duplicate spans (same IDs). |
| Without auth, anyone who can reach the port can write data | Default bind is loopback, and startup warns when exposed without auth. |
