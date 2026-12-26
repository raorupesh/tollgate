# Tollgate — Building an OpenTelemetry trace gateway

I built a Go gateway to preserve evidence of failures, protect sensitive data and handle backend outages.

**Backend & infrastructure engineering** · Independent project · Distributed systems and observability

[GitHub](https://github.com/raorupesh/tollgate) · [90-second demo](tollgate-demo.mp4) · [Interactive case study](index.html)

## Project highlights

| Result | Metric | Scope |
| --- | --- | --- |
| 100% | Error traces kept | 716 of 716 in the test |
| 45% | Fewer allocations | Per 500-span request |
| 1.6× | Sampler speedup | 8 logical processors |
| 88.7k | Spans per second | Single-core processing |

## 01. Why I built Tollgate

What happens when an application generates more telemetry than I can afford to store and analyze?

I started with a checkout. One request can touch inventory, payments, fraud detection and notifications. Each operation produces a span. The trace ID ties those spans together, but each service sends its data on its own schedule. The span that explains a failure might be the last to arrive.

I built Tollgate to explore how much diagnostic evidence I could keep while limiting the work each gateway takes on. I also wanted a single place to remove sensitive fields before they reached a tracing backend. That combination forced me to think through concurrency, data retention and recovery together.

## 02. Which requests are worth keeping?

Imagine a million traces an hour with a 1% failure rate. That gives me 10,000 failures. If I select 10% of requests at random before I know their outcome, I expect to keep only 1,000 of those failures. The other 9,000 are likely to be missing when an engineer starts investigating.

I chose tail sampling so the gateway can use the outcome of a request to decide whether to retain it. The cost is time and memory. I have to hold spans while I wait, and I need a way to decide when I have waited long enough.

## 03. How a trace moves through Tollgate

I chose Go for its concurrency tools, gRPC and Protocol Buffers support, and built-in profiling. I could use channels to pass work between stages, then measure where goroutines were waiting with pprof. Those measurements eventually changed the sampler design.

Applications send OTLP traces over HTTP or gRPC. I check credentials and quotas at admission, then place accepted requests in a queue bounded by both request count and span count. If enqueueing fails, I return the reserved quota.

Workers redact shared fields before flattening the nested OTLP data. Each span keeps its resource and instrumentation scope. The sampler groups spans by trace ID, and the batcher rebuilds the OTLP groups for export. Each destination has its own workers, retries and queue policy.

```mermaid
flowchart LR
  A[OTLP HTTP or gRPC] --> B[Auth and quotas] --> C[Bounded queue]
  C --> D[Redaction] --> E[Sharded sampler] --> F[Batcher]
  F --> G[Exporter A] --> I[Primary backend]
  F --> H[Exporter B] --> J[Secondary backend]
  G -->|Spill| K[Disk queue] -->|Replay| G
```

## 04. What if the error arrives last?

The hardest problem was deciding when to let go of a trace. There is no reliable event that tells me every service has finished sending its spans. Waiting indefinitely would allow missing spans to consume memory indefinitely. Extending every deadline would delay healthy requests too.

I gave traces a ten-second window in the reference configuration. If the root is missing, I allow up to 30 seconds from the first observation. I set the buffer targets at 50,000 traces and 200,000 spans. When a shard reaches capacity, I evaluate the oldest trace there early.

The second part of the solution is a bounded cache. I remember the decision for up to 60 seconds, with a target capacity of 100,000 decisions. Busy shards can evict entries sooner. A late error, slow root or debug span can turn a cached drop into a keep.

In my focused test I disabled the extra root wait. An ordinary child arrived first and was discarded at the deadline. An error root then arrived for the same trace ID, followed by another child. The test verified that two spans reached the sink and the override counter increased once.

The first child was gone. I accepted a partial trace because preserving discarded spans for possible recovery would increase memory use and extend the lifetime of sensitive data. That distinction is the most important part of the design to me.

| Alternative | Cost |
|---|---|
| Wait indefinitely | Incomplete traces can accumulate forever |
| Extend every deadline | More delay for ordinary traces |
| Store every discarded span | Higher storage and privacy costs |
| Remember decisions | Recovery can yield a partial trace |

## 05. Five ways a trace can qualify

I check for an explicit ERROR status on any span first. For latency, I compare the root duration with the service’s own history. A 500 ms request may be routine for reporting and unusual for authentication. The reference window holds 1,000 durations and starts reporting a p99 after 100 observations. I can also set an absolute threshold.

I added debug attributes for targeted investigations. For ordinary traffic I mix the trace ID into a deterministic value and compare it with the configured probability. The same ID and probability give the same result across replicas. That consistency applies only to this rule. Replicas still need to see the same spans to agree about errors.

Finally, I wanted low-volume services to stay visible. The coverage policy targets five eligible server or consumer spans per service per minute by default. I use an exponentially weighted moving average of traffic and a pacing rule to spread selections over the minute. I count eligible spans already kept by other policies. A sudden stop in traffic can still leave the target unmet.

## 06. Keeping sensitive content out of traces

I wanted engineers to be able to follow a recurring issue without exposing a customer’s email address. I used HMAC-SHA256 for selected identifiers so the same value produces a consistent pseudonym under the same key. To correlate across replicas I need a shared protected key. A process-generated key changes on restart.

I added key-based removal and detectors for emails, bearer credentials, JWTs and card numbers. The card detector checks length, issuer ranges and the Luhn checksum to reduce false positives. I also scan nested attributes, event names and status messages.

AI prompts and completions presented a different problem. Sensitive prose may have no recognizable pattern. I can remove or mask the entire configured attribute, including tool arguments. These rules need to match the fields an application actually sends. I still treat the resulting traces as sensitive.

Example with an abbreviated digest and synthetic input

| Field | Input | Output |
|---|---|---|
| service.name | ai-assistant | ai-assistant |
| user.email | alice@example.com | hmac-sha256:8f3a… |
| http.request.header.authorization | Bearer demo-token | Removed |
| gen_ai.prompt | Show my payment history | [REDACTED] |
| gen_ai.completion | Here are your transactions | [REDACTED] |

## 07. When the backend stops responding

I wanted a slow backend to produce a predictable response. With a blocking exporter, retries occupy workers and its queue fills. The batcher slows, workers stop draining ingest fast enough and the receiver eventually asks clients to back off.

I tested that chain with a simulated outage, one pipeline worker, four request slots, a 400-span limit and one exporter queue slot. I disabled sampling to isolate admission behavior. The gateway returned HTTP 429 with a one-second Retry-After hint and reported that it was no longer ready. After I restored the backend, the test checked both a successful request and receipt of data downstream.

For a secondary destination, I can choose to spill or drop work when its queue fills. I use exponential backoff and jitter for transient failures. The optional disk queue writes a temporary file, syncs it and renames it so completed batches can be replayed after restart.

The timing of acknowledgements matters. A successful ingress response means I accepted work into memory. A crash can still lose it. If a destination accepts a persisted batch just before the local file is removed, a crash can also cause duplicate delivery.

## 08. The cost of a two-digit string

A profile showed that the card scanner accounted for about 23% of allocations. Even a value like “12” caused it to allocate temporary slices. I changed the scanner to count digits first so short sequences could exit early.

I also found that the bearer-token precheck lowercased every string. I replaced that copy with an ASCII case-insensitive search. I reran the redaction and card fuzz tests after those changes.

On a 500-span request, allocations dropped from 25,646 to 14,143. The 45% reduction in allocation count translated to about 15% fewer allocated bytes. The single-core benchmark covered protobuf decoding, redaction, flattening, regrouping and encoding. Network delivery was outside the measurement.

| Measurement | Before | After | Change |
| --- | --- | --- | --- |
| Allocations per request | 25,646 | 14,143 | 45% fewer |
| Allocated bytes | 964 KB | 823 KB | 15% fewer |
| Spans per second | 75,500 | 88,700 | 17% higher |
| String scan time | 1,507 ns | 422 ns | 3.6× faster |
| String allocations | 10 | 0 | Zero on test input |

## 09. Why more workers stopped helping

Adding workers barely changed throughput with a single sampler lock. A mutex profile attributed about 85% of mutex wait to the sampler’s Add path. I was making unrelated traces wait for one another.

I partitioned the sampler by trace ID. Each shard owns its lock, trace buffer and decision cache. Spans for the same trace stay together. I kept service latency and coverage history shared so each service retains one view of its traffic.

At GOMAXPROCS=8 the median parallel sampler rate rose from 186,550 to 306,900 spans per second across five runs. Increasing shard count further did not keep improving performance. Shared policy evaluation, garbage collection and four physical cores still constrained the workload.

| GOMAXPROCS | Single lock (spans/s) | Automatic (spans/s) | Speedup |
| --- | --- | --- | --- |
| 1 | 191,584 | 221,101 | Run variation |
| 2 | 193,972 | 229,460 | 1.2× |
| 4 | 191,851 | 266,411 | 1.4× |
| 8 | 186,550 | 306,900 | 1.6× |

## 10. What reached the second gateway?

I used a traffic generator and two gateway instances. The first applied authentication, redaction and sampling with a 10% baseline. The second had sampling disabled so I could compare its input with the first gateway’s output.

The generator sent 716 healthy traces over gRPC and 716 error traces over HTTP. Each trace contained three spans. I retained all 716 error traces and 70 healthy traces. Of the healthy traces, 67 qualified by probability and three more by the coverage policy. The second gateway received exactly 2,358 spans.

That result gave me a count I could reconcile end to end. The test had an unusually high error rate and different payload mixes across transports. I would need a representative workload to estimate cost savings or compare protocols.

In a separate 20-second load run, the gateway processed 68,316 spans with zero reported rejections or export failures. Its working set was 41 MB and the sampler drained to zero. The generator shared the laptop, so the observed 3,400 spans per second does not establish maximum capacity.

| Result | Count |
|---|---:|
| Traces generated | 1,432 |
| Error traces retained | 716 / 716 |
| Healthy traces retained | 70 / 716 |
| Exported spans | 2,358 |
| Received spans | 2,358 |

## 11. Operating the gateway

I added Prometheus counters for sampling decisions, retries and export failures, plus gauges for queue pressure. Readiness tells a load balancer when to stop sending work. Health tells me whether the process responds. I keep profiling optional because a memory profile can expose sensitive details.

I use strict YAML validation and can reload redaction, rate limits and sampling policies while the process runs. If the new file fails validation, the previous configuration stays active. Shard count and listener changes still require a restart.

I added TLS and mutual TLS support, tenant authentication, Docker packaging and a Compose demo. During shutdown I stop accepting work, drain the workers, decide pending traces, flush the final batch and close the exporters. A shutdown deadline limits how long the process can wait.

## 12. What I learned

I used to think about a queue mainly in terms of throughput. This project made me ask what happens to the next request when that queue fills. The answer affects clients, recovery time and the evidence available to an engineer during an incident.

I learned to separate the guarantees I can test. Accepting a request, keeping a trace and delivering a batch are three different events. A useful dashboard has to make each one visible.

Profiling changed where I spent my time. The short digit strings and the contended sampler lock were both easy to miss in a code review. Measuring them gave me a specific change to make and a way to check whether it helped.

## 13. What I would build next

I would start with trace-ID-aware routing and test what happens to active traces during a rolling restart. Then I would carry tenant identity through sampling history and export routing for stronger isolation.

I would also put the generator, gateway and backend on separate hosts, measure saturation and GC pauses, and use those results to set Kubernetes resource limits and scaling policies.

The experiment I care about most is replaying labeled incidents at the same storage budget. I want to know whether the traces I keep help an engineer identify the cause of a failure sooner.

## 14. Why this work matters to me

A sampling deadline determines what an engineer can see. A retry policy determines how much work a recovering backend has to absorb. Even a small allocation can matter when it happens on every request.

Building Tollgate reinforced the kind of engineering I want to pursue: reliable backend platforms, distributed systems and cloud infrastructure whose behavior I can explain under pressure.

## Technology and measurement notes

Go · OpenTelemetry · gRPC · HTTP · Protocol Buffers · JSON · Prometheus · Docker Compose · TLS/mTLS · HMAC-SHA256 · pprof · Go benchmarks, race detection and fuzzing · GitHub Actions

I measured these workloads on a Windows 11 laptop with an Intel Core i5-10210U, four physical cores and eight hardware threads, using Go 1.27.5. The parallel sampler figures are medians of five runs with substantial laptop variation. The single-worker result compares two one-shard configurations. The full measurements are recorded in docs/BENCHMARKS.md.

Five focused tests passed during the demo run. I used these commands to exercise redaction, late decisions, missing roots, outage recovery and disk persistence.

```sh
go test ./internal/pipeline -run 'Test(LateErrorOverridesDrop|RootlessTraceWaitsForRoot|NoPIISurvivesRedaction)$' -count=1 -v
go test ./internal/app -run 'Test(BackendOutageBackpressureAndRecovery|BackendOutageDiskQueue)$' -count=1 -v
```
