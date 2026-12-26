# Architecture Decision Records

Each ADR records one significant decision: its context, the options considered and the
consequences. New ADRs copy [`template.md`](template.md) and take the next number. ADRs are
never edited after acceptance, only superseded.

| # | Decision | Status |
|---|---|---|
| [0001](0001-admission-in-receivers.md) | Rate limiting and enqueue happen synchronously in the receivers | Accepted |
| [0002](0002-flattened-span-model.md) | Flatten OTLP requests into per-span values that share resources | Accepted |
| [0003](0003-deterministic-probabilistic-sampling.md) | Probabilistic sampling is a deterministic function of the trace ID | Accepted (scaling claim corrected by 0007) |
| [0004](0004-floor-policy-selection-sampling.md) | Floor policy uses selection sampling plus pacing, not first-N | Accepted |
| [0005](0005-disk-queue-file-per-batch.md) | Disk queue stores one atomically written file per batch | Accepted |
| [0006](0006-redact-first-keyed-hashing.md) | Redact before buffering; hash with a keyed HMAC | Accepted |
| [0007](0007-replicas-need-trace-id-routing.md) | Multiple replicas need spans routed by trace ID | Accepted |
| [0008](0008-late-override-and-root-wait.md) | A late error or slow root overrides a cached drop; rootless traces wait for their root | Accepted |
| [0009](0009-sharded-tail-sampler.md) | Shard the tail sampler by trace ID | Accepted |
| [0010](0010-exporter-queue-full-policy.md) | Per-exporter queue-full policy, blocking by default | Accepted |
