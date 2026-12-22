# Benchmarks

All numbers on this page were measured; anything not yet measured is marked _pending_.

**Environment for the results below:** Intel Core i5-10210U (4C/8T, 1.6 GHz base, laptop),
Windows 11, Go 1.27.5 (Green Tea GC, the default since Go 1.26). Laptop numbers are noisy;
treat them as relative, not absolute.

## 1. Micro-benchmarks (`go test -bench`)

Reproduce with `make bench`, or
`go test -run='^$' -bench=. -benchmem -cpu=1,4 ./internal/pipeline`.

| Benchmark | What it measures | Result (1 core) |
|---|---|---|
| `BenchmarkDecodeProcessEncode` | protobuf decode → redaction → flatten → regroup → protobuf encode, 500 spans with 4–5 attributes each | **~88,700 spans/s per core**, 24 MB/s, 1,647 B and 28 allocs per span |
| `BenchmarkRedactString` | value detectors on a typical 80-byte attribute | **422 ns, 0 allocs** |
| `BenchmarkTailSamplerAdd` | buffer and decide 500 spans (100 traces) | **~1.45 M spans/s per core** |

The `-cpu=4` results match `-cpu=1`, as expected: each benchmark is one goroutine. Gateway
throughput scales with `pipeline.workers`.

### Optimisation case study: 45% fewer allocations on the hot path

The first profile of `BenchmarkDecodeProcessEncode` (`-cpuprofile` / `-memprofile`, then
`go tool pprof -top`) showed two problems in Tollgate's own code. Everything else was protobuf
decoding:

| Hotspot | Share | Cause |
|---|---|---|
| `findCards` | 23% of allocations | three slices allocated for **every** digit run, even `"12"` |
| `strings.ToLower` (bearer-token prefilter) | 7% of allocations, 6% of CPU | lower-cased a copy of **every** attribute value to look for "bearer" |

Fixes ([`creditcard.go`](../internal/pipeline/creditcard.go),
[`redact.go`](../internal/pipeline/redact.go)):

1. Measure each digit run without allocating first, and examine only runs with at least 12
   digits.
2. Replace `ToLower` + `Contains` with an allocation-free ASCII case-insensitive search.

| | Before | After | Change |
|---|---|---|---|
| Decode→process→encode throughput | 75,500 spans/s | 88,700 spans/s | **+17%** |
| Allocations per 500-span request | 25,646 | 14,143 | **−45%** |
| Bytes allocated per request | 964 KB | 823 KB | −15% |
| `RedactString` | 1,507 ns, 10 allocs | 422 ns, 0 allocs | **3.6× faster** |

Both fixes were re-fuzzed (`FuzzRedact`, `FuzzLuhnCards`) afterwards with no findings. The
remaining cost is dominated by protobuf reflection in `proto.Unmarshal` and `proto.Marshal`.
The next candidate is `vtprotobuf`-style generated marshalers.

## 2. End-to-end smoke and load test (real binary, real load generator)

Setup: `telemetrygen` (from opentelemetry-collector-contrib, v0.167) → **gateway A**
(auth, redaction, tail sampling with p = 0.1, floor on) → OTLP/**gRPC** exporter →
**gateway B** (sampling off). Both gateways are the release binary on the same laptop.

**Correctness run:** 716 OK traces over gRPC and 716 ERROR traces over OTLP/HTTP, each trace
3 spans.

| Check | Expected | Observed |
|---|---|---|
| Wrong bearer token | rejected | `Unauthenticated: missing or invalid bearer token` |
| Error traces kept | 716 / 716 | **716 / 716** (`reason="error"`) |
| OK traces kept at p = 0.1 | ≈ 10% | 67 probabilistic (9.4%) + 3 floor |
| Spans exported by A | (716 + 67 + 3) × 3 = 2,358 | **2,358** |
| Spans received by B | 2,358 | **2,358** |
| Rejections / warnings | 0 | 0 / 0 |

**Sustained load:** `telemetrygen --rate 2000 --workers 4 --duration 20s --child-spans 2` gave
68,316 spans in 20 s, with **0 rejections, 0 export failures**, the sampler buffer drained to
0 afterwards, and gateway A at **41 MB working set and 3 CPU-seconds** for the whole session.
The load generator on the same 4-core laptop was the bottleneck, not the gateway.

## 3. Throughput per core (pending)

Method ([`bench/load.sh`](../bench/load.sh)): run `telemetrygen` on a separate machine at
increasing rates against Tollgate pinned with `GOMAXPROCS=1` (then 4). Record the highest rate
before `tollgate_receiver_spans_rejected_total` starts increasing, plus steady-state RSS and
GC pause quantiles from `go_gc_*`.

| Cores | Max sustained spans/s before rejections | RSS at steady state | GC pause p99 |
|---|---|---|---|
| 1 | _pending_ | _pending_ | _pending_ |
| 4 | _pending_ | _pending_ | _pending_ |

## 4. Sampling vs root-cause accuracy (pending)

The experiment design is in [SAMPLING.md](SAMPLING.md#experiment-does-sampling-hurt-root-cause-accuracy).
