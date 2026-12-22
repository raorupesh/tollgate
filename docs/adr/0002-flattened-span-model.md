# 0002. Flatten OTLP requests into per-span values that share resources

- Status: Accepted
- Date: 2026-12-20

## Context

OTLP nests spans as ResourceSpans → ScopeSpans → Span, grouped by *who sent them*. The tail
sampler needs spans grouped by *trace*, and a trace usually spans several requests and
services.

## Decision

Workers flatten each request into `spans.Span{Resource *, Scope *, Span *}` values. Spans from
the same group share one `Resource` and `Scope` pointer, so nothing is copied. The batcher
regroups by pointer identity into ResourceSpans before export (`spans.Group`). Redaction runs
on the nested form **before** flattening, so each shared resource is redacted exactly once.

## Alternatives considered

- **Copying resource attributes into each span:** simple, but multiplies memory by the number of
  resource attributes.
- **Converting to an internal pdata-like model:** more code and another conversion per span,
  with no benefit at this scale.

## Consequences

- Flatten → Group round-trips exactly (`TestGroupRoundTrip`).
- Spans of one original resource may be regrouped with spans from other requests; resources
  that are equal but are different objects are not merged. This is harmless to OTLP backends.
