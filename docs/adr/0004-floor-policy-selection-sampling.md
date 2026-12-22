# 0004. Floor policy uses selection sampling plus pacing, not first-N

- Status: Accepted
- Date: 2026-12-20

## Context

Causeway needs at least 5 SERVER/CONSUMER spans per service per minute, "chosen uniformly".
Decisions are online: a minute's total candidate count is unknown until it ends, and traces
cannot be revisited.

## Decision

Keep a candidate with probability `(min − kept) / estimated remaining candidates` (Knuth's
Algorithm S), with the remaining count estimated from a per-service EWMA of previous minutes.
In addition, force a keep whenever `kept < round(min × progress)`, so that a bad estimate
(traffic drop) still meets the floor. Progress comes from the span start time. Services with
no history are greedy until the floor is met.

## Alternatives considered

- **First N per minute:** trivially guarantees the floor, but biases kept spans to the start of
  each minute and skews latency statistics.
- **Reservoir sampling with delayed release:** exactly uniform, but holds a minute of traces
  in memory and adds a minute of latency.

## Consequences

- The floor is met in tests at 0.2–10 candidates/s, the spread is verified, and overshoot is
  bounded.
- Uniformity is approximate when traffic changes sharply between minutes.
