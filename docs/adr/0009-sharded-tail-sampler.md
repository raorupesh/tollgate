# 0009. Shard the tail sampler by trace ID

- Status: Accepted
- Date: 2026-12-23

## Context

All pipeline workers called `TailSampler.Add` under one mutex. A mutex profile put 85% of
mutex wait in `Add`, and a parallel benchmark showed throughput falling as cores were added
(4.0 µs per op on 1 core, 8.0 µs on 8). More `pipeline.workers` therefore could not use more
CPU.

## Decision

Split the sampler into `sampling.shards` shards (default `GOMAXPROCS`, at most 256) by a hash
of the trace ID, mixed differently from the probability hash so shard choice and keep
decisions are independent. Each shard has its own lock, buffer, decision cache and an equal
share (rounded up) of `max_traces`, `max_spans` and `decision_cache_size`. The latency
windows, the floor policy and the random source stay shared behind one `policyMu`, which is
taken only while evaluating a trace. Lock order: shard lock, then `policyMu`.

## Alternatives considered

- **Many more shards than cores (32, 64):** measured slower than one per core on the test
  laptop, because more shards mean smaller per-shard batches and more map overhead.
- **Lock-free structures:** much more code for a buffer that also needs ordered eviction.
- **One sampler per worker with a router in front:** equivalent to sharding, with an extra
  hand-off.

## Consequences

- Parallel sampler throughput rose about 1.6× on 8 logical cores (~187k → ~307k spans/s). It
  is not linear: about a third of CPU went to garbage collection.
- Eviction is per shard, so the oldest trace in a full shard is evicted even if an older one
  sits in another shard. The total caps still hold (up to `shards − 1` over, from rounding).
- The shard count is fixed at start; changing `sampling.shards` needs a restart.
