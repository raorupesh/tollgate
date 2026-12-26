# 0008. A late error or slow root overrides a cached drop; rootless traces wait for their root

- Status: Accepted
- Date: 2026-12-23

## Context

The sampler decided each trace once, `decision_wait` after its first span, and cached the
decision for late spans. The root span usually ends last and often carries the error or the
latency, so a trace whose root ended after `decision_wait` was decided without it. If the
earlier spans were fine and the trace lost the probability check, it was dropped, and the
cached "drop" then also discarded the late `ERROR` span or slow root. Three tests reproduced
this (late error, late slow root, error after a memory-cap eviction); all three traces were
dropped.

## Decision

1. **Wait for the root.** A trace with no root span when `decision_wait` ends stays buffered
   until its root arrives (then it is decided at once) or until `max_decision_wait` (default
   30s), whichever comes first. These traces still count against the memory caps and are the
   first evicted.
2. **Override a cached drop.** A span that arrives after its trace was dropped, and that would
   have kept the trace on its own (an `ERROR` span, a root slower than the latency threshold,
   or a debug span), changes the cached decision to keep. That span and later spans of the
   trace are kept. `sampler_decision_overrides_total{reason}` counts overrides.

## Alternatives considered

- **Longer `decision_wait` for every trace:** costs memory and latency for all traces, not
  just the ones missing a root.
- **Keep dropped spans for a while so an override can recover them:** this needs a second
  buffer as large as the first, which defeats the memory caps.
- **Override a keep with a drop:** never useful; a kept trace stays kept.

## Consequences

- Error and slow traces whose deciding span arrives late are kept. They can be partial: spans
  dropped before the override are gone.
- Rootless traces use memory for up to `max_decision_wait`. Capacity planning has to allow for
  that, and `sampler_awaiting_root_traces` shows how many there are.
- Traces that never send a root (for example a trace started by a service outside the
  gateway's view) are delayed by `max_decision_wait` before export.
