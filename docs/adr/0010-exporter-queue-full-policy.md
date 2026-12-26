# 0010. Per-exporter queue-full policy, blocking by default

- Status: Accepted
- Date: 2026-12-23

## Context

The batcher hands every batch to each exporter in turn (`Fanout`). When one exporter's queue
is full, `Submit` blocks, so one slow backend stalls delivery to every other backend. A test
with one stalled and one healthy backend delivered only 2 of 10 batches to the healthy one in
2 seconds.

## Decision

Add `queue_full_policy` per exporter:

- `block` (default): wait for room. Backpressure reaches clients as 429 /
  `RESOURCE_EXHAUSTED`, and nothing is dropped, but one slow backend slows all of them.
- `drop`: never wait. The batch spills to the disk queue if it is enabled, otherwise it is
  dropped and counted in `exporter_spans_failed_total{reason="queue_full"}`.

## Alternatives considered

- **Always drop:** silently loses data in the common single-backend case, where backpressure is
  the right answer.
- **Unbounded per-exporter queues:** breaks the memory bounds.

## Consequences

- Operators choose per backend which matters more: completeness (`block`) or isolation
  (`drop`). A secondary backend is a natural fit for `drop`.
- With `drop` and no disk queue, data loss is possible and must be alerted on.
