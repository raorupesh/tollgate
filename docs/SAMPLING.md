# Sampling approach

Tollgate makes **tail-based** decisions: it waits until a trace has (probably) finished, then
keeps or drops the trace as a whole. That lets it keep the traces worth investigating
(errors, slow requests) while sampling routine traffic hard. The guarantee has limits, which
are listed [below](#limits).

## Why tail sampling

Head sampling decides when a trace starts, before anyone knows whether it will fail. At 1%
head sampling, 99% of failing requests are lost. Tail sampling sees the outcome first. It
costs **memory**, because spans are buffered per trace for `decision_wait`, and **latency**,
because data reaches the backend `decision_wait` later.

## Policies

| # | Policy | Keeps a trace when | Config |
|---|---|---|---|
| 1 | Error | any span has status `ERROR` | `sampling.keep_errors` |
| 2 | Latency | root span > the service's rolling pN (default p99), or > an absolute threshold | `sampling.latency.*` |
| 3 | Debug | a span or resource has a configured attribute (and value) | `sampling.debug_attributes` |
| 4 | Probabilistic | `hash(trace_id) < p`; per-service overrides | `sampling.probability`, `sampling.service_probability` |
| 5 | Floor | Causeway needs more spans from this (service, minute) | `sampling.floor.*` |

**Deterministic probabilistic sampling.** The trace ID is mixed with SplitMix64 and compared
against `p × 2⁶⁴`. Every Tollgate replica, and every late span of a trace, therefore makes
the same *probabilistic* decision with no coordination. Mixing matters because not every SDK
generates fully random trace IDs. This agreement covers policy 4 only. The error, latency,
debug and floor policies look at the spans one replica holds, so replicas that each see part
of a trace can disagree (see [Multiple replicas](#multiple-replicas)).

**Waiting for the root.** The root span often carries the error or the latency that decides a
trace, and it usually ends last. A trace whose root has not arrived when `decision_wait` ends
keeps waiting, up to `max_decision_wait` from its first span
(`tollgate_sampler_awaiting_root_traces`). It is decided as soon as the root arrives, or at
`max_decision_wait` with the spans it has. Set `max_decision_wait` equal to `decision_wait`
to turn the extra wait off.

**Late spans.** After a decision, the trace ID goes into a bounded cache for
`decision_cache_ttl`. Spans that arrive later follow the cached decision immediately instead
of starting a new buffer, with one exception: a late span that would have kept the trace (an
`ERROR` span, a root slower than the latency threshold, or a debug span) **overrides a cached
drop**. That span and every later span of the trace are kept, and
`tollgate_sampler_decision_overrides_total{reason}` counts the override. A late span never
turns a keep into a drop.

**Memory caps.** When `max_spans` or `max_traces` is reached, the oldest trace is decided
early with the spans it has (`tollgate_sampler_evictions_total`). An error trace evicted
early is still kept. If an evicted trace was dropped and its error arrives later, the
override above keeps the rest. A trace that never ends therefore cannot exhaust memory: there
is a unit test for exactly that.

**Sharding.** The buffer is split into `sampling.shards` shards by trace ID (default: one per
CPU), each with its own lock, decision cache and an equal share of `max_traces`, `max_spans`
and `decision_cache_size`. Every span of a trace lands on the same shard, so decisions are
unchanged. The latency windows and the floor policy are shared by all shards.

## Limits

- **Partial traces.** Tollgate does not keep dropped spans, so an override cannot bring back
  spans dropped before it. A trace saved by a late error contains the spans that arrived from
  the override on. The same holds for a trace evicted early under memory pressure.
- **Expired cache.** A span arriving after `decision_cache_ttl` (or after its cache entry was
  pushed out by `decision_cache_size`) starts a new buffer and is decided on its own.
- **`keep_errors: false`** or **`latency.enabled: false`** turns the matching override off.

### Multiple replicas

The tail policies need every span of a trace on the same replica. With a plain round-robin
load balancer, replica A can see the error and keep its half while replica B sees only
successful spans and drops its half. Only the probabilistic check is guaranteed to agree.

To run more than one replica, put a **trace-aware load balancer** in front that routes by
trace ID, for example the OpenTelemetry Collector's `loadbalancing` exporter with
`routing_key: traceID`. Built-in routing between Tollgate replicas (consistent hashing on the
trace ID) is not implemented; see
[ADR 0003](adr/0003-deterministic-probabilistic-sampling.md).

## The Causeway floor policy

Causeway (the RCA backend this gateway was built for) needs **at least 5 spans per service
per minute**. Below that it carries values forward and its signals weaken. Plain
probabilistic sampling at 1% gives a service with 200 requests/minute an expected 2 spans per
minute, which is below that floor.

The floor policy guarantees a minimum number of kept **candidate spans** (SERVER and CONSUMER
by default, which represent a service handling work) per **(service, minute)**, independent
of `p`.

### Spreading the floor across the minute

The obvious implementation, "keep the first N candidates of every minute", biases the kept
spans towards the first seconds of each minute. Causeway would then see a skewed latency
distribution. Tollgate instead combines two rules:

1. **Selection sampling.** A candidate is kept with probability

   ```
   (min − kept) / estimated_remaining_candidates_this_minute
   ```

   This is Knuth's *Algorithm S* (TAOCP Vol. 2, §3.4.2), which gives an exactly uniform
   sample when the remaining count is known. The remaining count is estimated from an EWMA of
   previous minutes' candidate counts for that service (α = 0.5).

2. **Pacing catch-up.** Because the estimate can be wrong (for example when traffic drops
   suddenly), a candidate is also kept whenever the bucket is a full slot behind schedule:
   `kept < round(min × progress_through_minute)`. Progress is measured from the span's own
   start time, so the decision delay does not distort it.

A service with fewer candidates in a minute than the floor keeps all of them. With no history
yet (a new service), the policy is greedy until the floor is met.

Properties verified by the tests in
[`floor_test.go`](../internal/pipeline/floor_test.go), at p = 0:

- at 0.2, 1 and 10 candidates per second, **every minute has at least 5** kept candidates, and
  steady traffic overshoots by a bounded amount;
- kept spans are **spread across the minute**: under half fall in the first 12 seconds,
  where first-N would put all of them;
- with 3 candidates per minute, all 3 are kept;
- the bucket table is capped (`max_services`), because `service.name` is client-controlled.

Traces already kept by another policy count towards the floor, so the floor only adds traces
when other policies keep too few.

## Experiment: does sampling hurt root-cause accuracy?

**Hypothesis.** Plain probabilistic sampling degrades Causeway's root-cause accuracy at low
rates. Tail sampling plus the floor policy keeps accuracy close to the unsampled baseline
while storing far fewer spans.

**Method.**

1. Replay the labelled incident corpus from Causeway's `eval/` harness, where each incident
   has a known root-cause service.
2. Route it through Tollgate under each configuration below. Everything else is fixed: same
   corpus, same Causeway version, `decision_wait` = 10s.
3. Record spans stored, and Causeway's top-1 and top-3 accuracy (correct root cause ranked
   first / within the first three).
4. Repeat each configuration 5 times with different trace-ID seeds and report the mean with a
   95% confidence interval.

| Sampling | Policy | Spans stored | Top-1 accuracy | Top-3 accuracy |
|---|---|---|---|---|
| 100% | none | _pending_ | _pending_ | _pending_ |
| 10% | probabilistic | _pending_ | _pending_ | _pending_ |
| 10% | tail + floor | _pending_ | _pending_ | _pending_ |
| 1% | probabilistic | _pending_ | _pending_ | _pending_ |
| 1% | tail + floor | _pending_ | _pending_ | _pending_ |

**Status: not run.** It needs the labelled incident corpus from Causeway, which is not part
of this repository, so every cell above is pending. Either outcome is worth publishing. If there is no difference, the honest finding is "probabilistic sampling is fine
down to X%".

The two configurations are expressed in Tollgate config as follows:

```yaml
# "probabilistic": disable everything except p
sampling: {probability: 0.01, keep_errors: false, latency: {enabled: false}, floor: {enabled: false}}

# "tail + floor": the defaults with p lowered
sampling: {probability: 0.01}
```
