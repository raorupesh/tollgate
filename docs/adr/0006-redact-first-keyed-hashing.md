# 0006. Redact before buffering; hash with a keyed HMAC

- Status: Accepted
- Date: 2026-12-20

## Context

Spans can carry PII, credentials and LLM prompts. Anything held in memory, written to the disk
queue, or forwarded becomes exposure. Operators sometimes need to correlate users without
seeing their identifiers.

## Decision

1. Redaction is the first step after admission, on the worker, before the sampler buffer,
   the batcher, the exporters and the disk queue.
2. The `hash` action is `HMAC-SHA256(key, value)` truncated to 128 bits, with the key from an
   env var (or random per process if unset, with a warning).
3. GenAI prompt and completion attributes are redacted wholesale by default; truncation is
   opt-in, and values are scanned **before** they are truncated, so partial secrets cannot
   slip past the detectors.
4. Card detection requires a plausible issuer prefix and length **and** a Luhn check, and only
   considers digit-group-aligned windows.

## Alternatives considered

- **Plain SHA-256:** low-entropy values (emails, user IDs) can be reversed with a dictionary.
- **Redacting in the exporter:** PII would sit in the sampler buffer and on disk.

## Consequences

- PII never reaches the disk queue or the backends (`TestNoPIISurvivesRedaction`,
  `FuzzRedact`, e2e).
- Redaction costs CPU on every span, including spans that are later dropped by sampling. The
  hot path is optimised (0 allocations per scanned string; see BENCHMARKS.md).
