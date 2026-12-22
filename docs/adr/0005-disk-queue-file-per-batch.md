# 0005. Disk queue stores one atomically written file per batch

- Status: Accepted
- Date: 2026-12-20

## Context

During a backend outage, the operator may prefer buffering to disk over rejecting clients.
The buffer must survive crashes without corrupting earlier data, and must be bounded.

## Decision

Each batch is serialised (OTLP protobuf) to a temp file in the queue directory, fsynced, then
renamed to a zero-padded sequence number. FIFO order is the lexical order of the names. On
start, stray `*.tmp` files are deleted and existing segments are resumed. Size is capped by
`max_bytes`. A replayer sends the oldest file and deletes it only after success
(at-least-once delivery).

## Alternatives considered

- **Append-only log with offsets:** fewer files, but needs checksums, compaction and
  torn-tail recovery logic. More code for little gain at batch granularity.
- **Embedded KV store (bbolt, badger):** an extra dependency, and its file format is opaque to
  operators.

## Consequences

- Crash-safe with very little code; operators can inspect or delete individual batches.
- One fsync per batch limits spill throughput to the disk's fsync rate. That is acceptable for
  an outage buffer.
