# Software development lifecycle

How Tollgate goes from requirement to running release.

## Lifecycle overview

```mermaid
flowchart LR
  R[1. Requirements<br/>issue + acceptance criteria] --> D[2. Design<br/>ADR for architectural changes]
  D --> I[3. Implementation<br/>feature branch, tests first-class]
  I --> V[4. Verification<br/>local gate + CI gate + review]
  V --> Rel[5. Release<br/>semver tag, changelog, image]
  Rel --> O[6. Operate<br/>metrics, alerts, runbooks]
  O -- incidents, feedback --> R
```

| Phase | Artifacts | Exit criteria |
|---|---|---|
| Requirements | GitHub issue (template), acceptance criteria, [traceability matrix](#requirements-traceability) | criteria are testable |
| Design | [ADR](adr/) for anything that changes architecture, data flow or a security boundary; [threat model](THREAT_MODEL.md) update for new inputs or storage | ADR accepted |
| Implementation | branch + commits ([Conventional Commits](https://www.conventionalcommits.org/)) | [Definition of Done](#definition-of-done) |
| Verification | CI run, PR review by a code owner | all required checks green |
| Release | tag `vX.Y.Z`, `CHANGELOG.md`, container image | [release checklist](#release-process) done |
| Operate | dashboards, [alerts and runbooks](OPERATIONS.md) | SLOs met; incidents feed back into issues |

## Branching and review workflow

Trunk-based development with short-lived branches:

```mermaid
gitGraph
  commit id: "main"
  branch feat/floor-policy
  checkout feat/floor-policy
  commit id: "feat: floor policy"
  commit id: "test: floor spread"
  checkout main
  merge feat/floor-policy id: "squash merge (PR, CI green, 1 review)"
  branch fix/redact-partial
  checkout fix/redact-partial
  commit id: "fix: scan before truncate"
  checkout main
  merge fix/redact-partial
  commit id: "v0.1.0" tag: "v0.1.0"
```

- `main` is always releasable. Direct pushes are blocked by branch protection.
- Branch names: `feat/…`, `fix/…`, `perf/…`, `docs/…`, `chore/…`, `ci/…`.
- Pull requests use the [template](../.github/pull_request_template.md) and squash-merge.
  Changes to security-sensitive paths need a code-owner review
  ([CODEOWNERS](../.github/CODEOWNERS)).

Recommended branch protection for `main`: require a PR, 1 approval, a code-owner review,
these status checks (Lint, Test, Fuzz, Vulnerability scan, Container build + scan, and CodeQL
once it runs), linear history, and no force pushes.

## CI/CD pipeline

```mermaid
flowchart TD
  PR[Push / pull request] --> L[Lint<br/>gofmt, go mod tidy -diff, go vet, golangci-lint incl. gosec]
  PR --> T[Test<br/>go test -race -shuffle, coverage artifact]
  PR --> F[Fuzz 60s each<br/>FuzzRedact, FuzzLuhnCards, FuzzDecodeOTLPJSON]
  PR --> B[Bench smoke<br/>every benchmark runs once]
  PR --> S[govulncheck]
  PR --> CQ[CodeQL security-and-quality<br/>public repo only]
  PR --> DR[Dependency review<br/>high-severity CVEs, licences<br/>public repo only]
  L --> DK[Container build<br/>validate bundled config, non-root check,<br/>compose config, Trivy HIGH/CRITICAL]
  T --> DK
  DK --> M{All green + review}
  F --> M
  B --> M
  S --> M
  CQ --> M
  DR --> M
  M --> Merge[Squash merge to main]
  Merge --> SC[OpenSSF Scorecard<br/>public repo only]
```

Workflows live in [`.github/workflows/`](../.github/workflows/). All actions are pinned to
commit SHAs, permissions default to `contents: read`, and Dependabot keeps Go modules,
actions and base images current.

CodeQL and OpenSSF Scorecard run on pushes to the public repository. Dependency
review runs on pull requests. The workflows skip these checks for private repositories.

## Testing strategy

| Level | Scope | Where |
|---|---|---|
| Unit | each policy, detector, codec, limiter, queue, backoff, disk queue | `internal/*/…_test.go` |
| Property / fuzz | redaction never leaks an embedded secret, keeps valid UTF-8 and is idempotent; JSON decode round-trips; card scanner ranges are valid | `FuzzRedact`, `FuzzLuhnCards`, `FuzzDecodeOTLPJSON` |
| Component | receivers over real sockets (gRPC and HTTP), TLS/mTLS handshakes, admin auth | `internal/receiver`, `internal/tlsutil`, `internal/admin` |
| End-to-end | the whole gateway in-process against a fake backend: both transports, redaction, sampling, metrics, outage → 429 → recovery, outage → disk → replay, graceful drain, hot reload; goroutine-leak checked | `internal/app/app_test.go` |
| Concurrency | every test under `-race` in CI; `-shuffle=on` to catch order dependence | CI |
| Performance | micro-benchmarks, plus a load script with telemetrygen | `bench_test.go`, `bench/` |

## Definition of Done

- [ ] Acceptance criteria met and demonstrated by tests, including failure paths
- [ ] `make lint test` pass locally; CI green
- [ ] Any new buffer or map keyed by client data is capped, metered and tested at its cap
- [ ] Any new drop path increments a counter with a reason
- [ ] Docs updated: README / ARCHITECTURE / WORKFLOWS / DATA_MODEL / CONFIGURATION / OPERATIONS /
      example config; Mermaid diagrams render
- [ ] Threat model reviewed if a trust boundary, input or storage changed
- [ ] `CHANGELOG.md` updated
- [ ] Reviewed and approved by a code owner

## Release process

1. Make sure `main` is green, and move `CHANGELOG.md` "Unreleased" into `## [X.Y.Z] - date`.
2. Tag: `git tag -s vX.Y.Z -m "vX.Y.Z" && git push origin vX.Y.Z`.
3. Build the image with `VERSION=vX.Y.Z` (`make docker`) and push it to the registry; the
   image embeds the version (`tollgate -version`).
4. Publish GitHub release notes from the changelog section.
5. Roll out with `tollgate -validate` against the production config first, then a canary
   replica, watching `receiver_spans_rejected_total` and `exporter_spans_failed_total`.

Versioning follows [SemVer](https://semver.org/). Before 1.0, minor versions may change the
config schema; such changes are called out in the changelog.

## Requirements traceability

Requirements from the project specification, mapped to implementation and verification.

| # | Requirement | Implementation | Verified by |
|---|---|---|---|
| R1 | Accept OTLP over gRPC | `receiver/grpc.go` | `TestGRPCAuthAndAccept`, e2e `TestEndToEndBothTransports` |
| R2 | Accept OTLP/HTTP: protobuf, JSON, gzip | `receiver/http.go`, `otlpjson` | `TestHTTPAcceptsProtoJSONAndGzip`, `FuzzDecodeOTLPJSON` |
| R3 | Request size limits | `receiver/http.go`, `grpc.MaxRecvMsgSize` | `TestHTTPRejections` (too large, zip bomb), `TestGRPCMessageTooLarge` |
| R4 | Bearer-token auth | `auth`, receiver auth before decode | `auth_test.go`, `TestHTTPRejections` |
| R5 | YAML config with validation | `config` | `config_test.go`, `TestExampleConfigsAreValid`, `TestExampleConfigMatchesDefaults`, `TestValidateHeadersAndPorts` |
| R6 | OTLP/HTTP exporter to Causeway | `exporter/otlphttp.go` | `TestHTTPExportSuccessProtoAndJSON`, e2e |
| R7 | Second backend over OTLP | `exporter/otlpgrpc.go`, fan-out | `TestClassifyGRPC`, smoke test (gRPC exporter → gateway B) |
| R8 | Graceful shutdown drains in-flight batches | `app.Shutdown` | `TestGracefulShutdownDrains`, `TestShutdownDeadlineSpillsInFlight` |
| R9 | Bounded queue; full → retryable rejection; never block forever or grow without bound; a slow exporter can be kept from stalling the others | `pipeline/queue.go`, admission, `exporter.Submit` | `TestQueueBounds`, `TestHTTPQueueFullReturns429WithRetryAfter`, `TestBackendOutageBackpressureAndRecovery`, `TestQueueFullPolicyIsolatesExporters` |
| R10 | OTLP retry semantics (429/503, RESOURCE_EXHAUSTED/UNAVAILABLE, Retry-After, RetryInfo) | `exporter/retry.go`, `otlphttp.go`, `otlpgrpc.go`, `receiver/grpc.go` | `TestHTTPRetryOn503ThenSuccess`, `TestRetryAfterIsHonoured`, `TestHTTPNonRetryableIsNotRetried`, `TestClassifyGRPC`, `TestParseRetryAfter` |
| R11 | Batcher: max spans, bytes, wait | `pipeline/batcher.go` | `TestBatcherMaxSpansAndShutdownFlush`, `TestBatcherMaxWait`, `TestBatcherMaxBytes` |
| R12 | Retry with exponential backoff and jitter | `exporter/retry.go` | `TestBackoffGrowsAndCaps`, `TestRetryExhaustionDrops` |
| R13 | Optional on-disk queue for outages | `exporter/diskqueue.go` | `TestDiskQueueSpillAndReplay`, `TestDiskQueueSurvivesRestart`, `TestDiskQueueOrderPermissionsAndTornWrites`, e2e `TestBackendOutageDiskQueue` |
| R14 | Prometheus metrics, pprof | `telemetry`, `admin` | `TestEndpointsAndReadiness`, e2e metric assertions |
| R15 | `/healthz`, `/readyz` | `admin` | `TestEndpointsAndReadiness`, e2e outage readiness check |
| R16 | Race detector in CI; benchmarks | `.github/workflows/ci.yml`, `bench_test.go` | CI |
| R17 | Per-tenant rate limit with Retry-After | `pipeline/ratelimit.go` | `TestRateLimiter*`, `TestHTTPRateLimitReturns429` |
| R18 | Redaction: key rules (hash/drop), emails, bearer/JWT, Luhn-checked cards, GenAI content | `pipeline/redact.go`, `creditcard.go` | `TestNoPIISurvivesRedaction`, `TestKeyRules`, `TestGenAIActions`, `TestFindCards`, `FuzzRedact` |
| R19 | Tail sampler: errors, rolling p99, debug attribute, probability p; a late error or slow root overrides a drop; wait for a missing root | `pipeline/tailsampler.go`, `latency.go` | `TestErrorTracesAlwaysKept`, `TestLatencyPolicyKeepsSlowTraces`, `TestDebugAttributeKeepsTrace`, `TestProbabilisticRateAndDeterminism`, `TestLateErrorOverridesDrop`, `TestLateSlowRootOverridesDrop`, `TestRootlessTraceWaitsForRoot`, `TestRootlessTraceDecidedAtMaxWait` |
| R20 | Memory cap with eviction; decision cache for late spans; caps hold when sharded | `tailsampler.go`, `decisioncache.go` | `TestMemoryCapEvictsOldest`, `TestTraceThatNeverEnds`, `TestDecisionWaitAndLateSpans`, `TestEvictedTraceLateErrorIsKept`, `TestRootlessWaitRespectsMemoryCaps`, `TestShardedSamplerCapsAndErrors`, `TestShardCountBounds`, `TestShardedSamplerConcurrentAdd` |
| R21 | Causeway floor: ≥ N SERVER/CONSUMER spans per (service, minute), chosen uniformly | `pipeline/floor.go` | `TestFloorGuaranteesMinimumPerMinute`, `TestFloorSpreadsAcrossTheMinute`, `TestFloorKeepsAllWhenTrafficBelowFloor` |
| R22 | Fuzz tests `FuzzRedact`, `FuzzDecodeOTLPJSON` | | CI fuzz job |
| R23 | Config hot reload (sampling, redaction) | `config/reload.go`, `app.Reload` | `TestWatcherAppliesValidAndRejectsInvalid`, `TestRunAppliesReloadedTickInterval`, e2e `TestHotReloadSampling` |
| R24 | Done-when: every error trace kept at every sampling rate | | `TestErrorTracesAlwaysKept` (p = 0 … 1) |
| R25 | Done-when: no test PII string survives redaction | | `TestNoPIISurvivesRedaction`, `FuzzRedact` |
| R26 | Done-when: backend down → Retry-After or disk buffer, bounded memory, self-recovery | | `TestBackendOutageBackpressureAndRecovery`, `TestBackendOutageDiskQueue` |
| R27 | Dockerfile, docker-compose | `Dockerfile`, `deploy/` | CI container job |
| R28 | Throughput benchmark per core; sampling-vs-accuracy experiment | `bench/`, [SAMPLING.md](SAMPLING.md) | _pending_ (sampler multi-core micro-benchmark done: `BenchmarkTailSamplerAddParallel`); see [BENCHMARKS.md](BENCHMARKS.md) |
| R29 | Stretch: Helm chart on kind; floor policy as a Collector processor | | _not started_ |
