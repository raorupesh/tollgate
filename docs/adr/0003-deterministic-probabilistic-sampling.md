# 0003. Probabilistic sampling is a deterministic function of the trace ID

- Status: Accepted. Its scaling consequence is corrected by [0007](0007-replicas-need-trace-id-routing.md).
- Date: 2026-12-20

## Context

Several Tollgate replicas can receive spans of the same trace. Late spans can arrive after the
decision cache has expired. Independent random coin flips would produce fragmented traces.

## Decision

`keep = splitmix64(hi64(trace_id) XOR lo64(trace_id)) < p × 2⁶⁴`. The mix step protects against
SDKs whose trace IDs are not uniformly random.

## Alternatives considered

- **`math/rand` per decision:** fragments traces across replicas.
- **W3C `th` threshold in `tracestate` (consistent probability sampling):** the right long-term
  answer for multi-stage sampling, but it needs SDK cooperation. Possible future work.

## Consequences

- Replicas agree on the probabilistic decision without coordination. *(Corrected by 0007:
  this alone does not make the gateway scale horizontally, because the other policies need
  every span of a trace on one replica.)*
- Tests can assert exact outcomes (`TestProbabilisticRateAndDeterminism`).
