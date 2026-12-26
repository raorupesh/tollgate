# 0007. Multiple replicas need spans routed by trace ID

- Status: Accepted
- Date: 2026-12-23

## Context

[ADR 0003](0003-deterministic-probabilistic-sampling.md) said deterministic sampling lets the
gateway scale horizontally. That holds only for the probabilistic policy. The error, latency,
debug and floor policies decide from the spans one replica has buffered. A test with two
replicas, each receiving half of a trace whose error span went to replica A, showed A keeping
its half and B dropping its half: the stored trace was split.

## Decision

Tollgate does not route spans between replicas. A deployment with more than one replica must
put a trace-aware load balancer in front that sends every span of a trace to the same
replica, for example the OpenTelemetry Collector's `loadbalancing` exporter with
`routing_key: traceID`. The docs say so wherever scale-out is mentioned. A single replica
scales up with CPU instead ([ADR 0009](0009-sharded-tail-sampler.md)).

## Alternatives considered

- **Consistent-hash forwarding inside Tollgate:** each replica forwards spans it does not own
  to the owner. This is the right long-term answer, but it needs membership discovery,
  rebalancing when replicas join or leave, and a forwarding path with its own backpressure.
  Future work.
- **Shared decision store (for example Redis):** replicas would agree on decisions, but every
  replica would still hold only part of each trace, and every span would cost a network round
  trip.

## Consequences

- Multi-replica deployments need one more component, and that component must route by trace
  ID, not round-robin.
- The claim "scales horizontally" is withdrawn until routing is built in.
