# 0001. Rate limiting and enqueue happen synchronously in the receivers

- Status: Accepted
- Date: 2026-12-20

## Context

The specification lists the tenant rate limiter as processor 1, after the ingest queue. But the
OTLP contract is that a client learns about overload **in the response to its request**
(429 + `Retry-After`, or `RESOURCE_EXHAUSTED` + `RetryInfo`), so it can back off and retry.
Once a request has been acknowledged and queued, the gateway can no longer reject it
retryably; it can only drop it.

## Decision

Admission runs synchronously on the request path, in this order:
authenticate → size limit → decode → rate limit → non-blocking enqueue. Rate-limit tokens are
reserved all-or-nothing across every key the request touches, and returned if the enqueue
fails. Everything after the queue (redaction, sampling, batching, export) runs on worker
goroutines.

## Alternatives considered

- **Rate-limit after the queue (as drawn in the spec):** rejected spans would be silently
  dropped instead of retried by the client, which loses data under bursts.
- **Blocking enqueue:** holds client connections open while the pipeline is slow, ties up
  memory per connection, and hides overload from clients.

## Consequences

- Overload is always visible to clients as a retryable error with a retry hint.
- Decode cost is paid before the rate-limit check (the span count must be known). Auth runs
  first, so only authenticated clients can make the gateway decode.
