# Operations guide

## Running

```sh
tollgate -config /etc/tollgate/tollgate.yaml        # run
tollgate -config tollgate.yaml -validate            # validate and exit (use in CI/CD before deploying)
echo -n "$TOKEN" | tollgate -hash-token             # produce token_sha256 for the config
tollgate -version
```

| Flag | Env | Meaning |
|---|---|---|
| `-config` | `TOLLGATE_CONFIG` | config path (default `tollgate.yaml`) |
| `-validate` | | validate the config and exit 0/1 |
| `-no-reload` | | disable config hot reload |
| `-hash-token` | | read a token on stdin and print its SHA-256 |
| `-version` | | print the version |

Exit codes: `0` clean shutdown, `1` config/startup error or errors during shutdown, `2` bad
flags. Signals: `SIGINT` and `SIGTERM` trigger a graceful drain bounded by
`shutdown_timeout`. Set your orchestrator's grace period a few seconds **longer** than that
(for example `terminationGracePeriodSeconds: 40` for the default 30s).

The container image runs `tollgate -config /etc/tollgate/tollgate.yaml`, and that built-in file
is the loopback-only reference config. Mount your own config over it (or pass `-config`);
inside a container the receivers must bind `0.0.0.0`, so enable `auth` too.

## Endpoints

| Endpoint | Port | Purpose |
|---|---|---|
| `POST /v1/traces` | 4318 | OTLP/HTTP (protobuf or JSON, optional gzip) |
| `opentelemetry.proto.collector.trace.v1.TraceService/Export` | 4317 | OTLP/gRPC (optional gzip) |
| `grpc.health.v1.Health` | 4317 | gRPC health (no auth) |
| `GET /healthz` | 8888 | liveness: the process is serving |
| `GET /readyz` | 8888 | readiness: not draining **and** ingest queue below `ready_high_watermark` |
| `GET /metrics` | 8888 | Prometheus / OpenMetrics |
| `/debug/pprof/*` | 8888 | profiling, only with `admin.pprof: true` |

## Key metrics

All metrics carry the `tollgate_` prefix.

| Metric | Type | Use it to |
|---|---|---|
| `receiver_spans_received_total{transport}` | counter | see the ingest rate |
| `receiver_spans_accepted_total{transport}` | counter | see the accepted rate |
| `receiver_spans_rejected_total{transport,reason}` | counter | catch backpressure (`queue_full`, `rate_limited`, `shutting_down`) |
| `receiver_requests_total{transport,outcome}` | counter | spot auth (`unauthenticated`), decode and size errors |
| `tenant_spans_total{tenant,outcome}` | counter | see per-tenant usage and throttling |
| `queue_spans`, `queue_requests`, `queue_capacity_*` | gauge | track ingest queue utilisation |
| `pipeline_processed_spans_total`, `pipeline_errors_total` | counter | see worker throughput and dropped requests (panics, hand-off failures) |
| `sampler_traces_total{decision,reason}` | counter | see why traces are kept or dropped |
| `sampler_buffered_spans`, `sampler_buffered_traces` | gauge | track tail-sampler memory |
| `sampler_evictions_total` | counter | see whether the sampler cap is too small for the traffic |
| `sampler_late_spans_total{decision}` | counter | judge whether `decision_wait` is too short |
| `sampler_floor_kept_traces_total` | counter | see how much the floor adds |
| `sampler_spans_total{decision}` | counter | see the span-level keep ratio |
| `redactions_total{rule,action}` | counter | confirm redaction rules fire |
| `batches_flushed_total{trigger}`, `batch_spans` | counter/histogram | see why batches flush and how full they are |
| `exporter_spans_exported_total{exporter}` | counter | see the export rate |
| `exporter_spans_failed_total{exporter,reason}` | counter | see data loss by reason |
| `exporter_request_duration_seconds{exporter,result}` | histogram | measure backend latency |
| `exporter_retries_total{exporter}`, `exporter_healthy{exporter}` | counter/gauge | see backend health |
| `exporter_queue_batches{exporter}` | gauge | see batches waiting for an export worker |
| `diskqueue_bytes`, `diskqueue_batches`, `diskqueue_spilled_total`, `diskqueue_replayed_total`, `diskqueue_dropped_total{reason}` | | track the outage buffer |
| `config_reloads_total{result}` | counter | catch failed hot reloads |
| `build_info{version,goversion}` | gauge | see which version is running |
| `go_*`, `process_*` | | track GC, memory, goroutines and CPU |

### Suggested alerts

```yaml
groups:
  - name: tollgate
    rules:
      - alert: TollgateRejectingData
        expr: sum(rate(tollgate_receiver_spans_rejected_total{reason=~"queue_full|rate_limited"}[5m])) > 0
        for: 10m
      - alert: TollgateExportFailing
        expr: sum by (exporter) (rate(tollgate_exporter_spans_failed_total[5m])) > 0
        for: 5m
      - alert: TollgateBackendUnhealthy
        expr: tollgate_exporter_healthy == 0
        for: 5m
      - alert: TollgateDiskQueueFilling
        expr: tollgate_diskqueue_bytes > 0.8 * 536870912   # match disk_queue.max_bytes
        for: 10m
      - alert: TollgateSamplerEvicting
        expr: rate(tollgate_sampler_evictions_total[5m]) > 0
        for: 15m
      - alert: TollgateConfigReloadFailed
        expr: increase(tollgate_config_reloads_total{result="failure"}[10m]) > 0
```

## Runbooks

**Clients get 429 / `RESOURCE_EXHAUSTED`**
1. Check `receiver_spans_rejected_total` by reason.
2. `rate_limited`: a tenant is over its limit. Check `tenant_spans_total`, then raise
   `rate_limit.overrides` (hot-reloadable) or talk to the tenant.
3. `queue_full`: the pipeline is slower than ingest. Check `exporter_healthy` and
   `exporter_request_duration_seconds`. If the backend is slow, this is backpressure working as
   designed: SDKs retry with backoff. If the backend is healthy and the CPU is saturated, scale
   out (the deterministic sampling means replicas agree on decisions) or add `pipeline.workers`.

**Backend outage**
- Without a disk queue: exporters retry for `max_elapsed_time`, then the queue fills, then
  clients get 429 with Retry-After and buffer on their side. Recovery is automatic.
- With a disk queue: batches spill to disk, so clients see no errors. Watch `diskqueue_bytes`
  against `max_bytes`. After recovery the replayer drains oldest-first; watch
  `diskqueue_replayed_total`.

**`sampler_evictions_total` rising**: there are more in-flight traces than
`max_traces`/`max_spans` allow for `decision_wait`. Either raise the caps (check memory
first) or lower `decision_wait`. Evicted traces are decided early, not lost.

**`sampler_late_spans_total` high**: spans arrive after their trace was decided. Raise
`decision_wait` or `decision_cache_ttl`.

**Memory higher than expected**: take a heap profile (`admin.pprof: true`, then
`go tool pprof http://127.0.0.1:8888/debug/pprof/heap`). The dominant terms are
`queue_max_spans + sampling.max_spans`, times the average span size.

## Capacity planning

Approximate steady-state memory:

```
(pipeline.queue_max_spans + sampling.max_spans + exporters × queue_size × batch.max_spans)
  × average decoded span size (~1–2 KiB with typical attributes)
```

With the defaults (200k + 200k + 2 × 16 × 8192 ≈ 660k spans), budget about **1–1.3 GiB** of
memory limit for worst-case backpressure. The smoke test idles at around 40 MiB.

## Hardening checklist

- [ ] `auth.enabled: true`, with tokens from `token_file` (mounted secret) or `token_sha256`
- [ ] `rate_limit.enabled: true` with `key: tenant`
- [ ] TLS on receivers (or terminated by a trusted proxy on the same host or pod); mTLS where
      clients support it
- [ ] Admin endpoint on loopback or an internal network, with `admin.auth_token_env` set;
      `pprof: false` in production
- [ ] `redaction.hash_key_env` set to a 32+ byte secret, so hashes are stable and keyed
- [ ] Review `redaction.attributes` and add custom patterns for your domain's identifiers
- [ ] Disk queue on a dedicated volume; `max_bytes` below the volume size
- [ ] Run the container read-only, as non-root, with all capabilities dropped (see
      `deploy/docker-compose.yaml`)
- [ ] CPU and memory limits set from the capacity formula above
- [ ] Alerts from this page wired up
- [ ] `tollgate -validate` runs in the deploy pipeline

## Kubernetes notes

- Liveness probe: `GET /healthz`. Readiness probe: `GET /readyz` (period 5s, failure
  threshold 2), so a saturated replica stops receiving new connections while it drains.
- Mount the config from a ConfigMap. Hot reload handles ConfigMap symlink swaps because the
  watcher observes the directory.
- Use a `PodDisruptionBudget` and `terminationGracePeriodSeconds` > `shutdown_timeout`.
- Put the disk queue on a `PersistentVolumeClaim` (StatefulSet) if outage buffering must
  survive pod rescheduling.
