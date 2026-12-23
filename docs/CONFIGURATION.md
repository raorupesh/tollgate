# Configuration

The fully commented reference is [`examples/tollgate.yaml`](../examples/tollgate.yaml), which
shows every key at its default value. A test (`TestExampleConfigMatchesDefaults`) compares it
with the built-in defaults, so it cannot drift from the code. The schema is drawn as an ER
diagram in [DATA_MODEL.md](DATA_MODEL.md#3-configuration-schema).

## Rules

- YAML, at most 1 MiB. **Unknown keys are rejected**, so a typo fails startup instead of
  silently falling back to a default.
- Every field is validated at startup and on reload, and all errors are reported at once.
- Keys you omit keep their defaults. **Lists replace the default list instead of extending
  it**: if you set `redaction.attributes`, include the default header-dropping and hashing
  rules you still want (copy them from the example file).
- An explicit `0` or `false` is kept. For example `exporters[].retry.jitter: 0` disables
  jitter, and `retry.enabled: false` disables retries.
- Exporter header names must be HTTP tokens (letters, digits, `-`, `_`, `.`) without the
  reserved `grpc-` prefix, and values must not contain control characters, so a header can
  never be split or injected.
- **Secrets are never written in the file.** Reference them instead:

  | Secret | Config key |
  |---|---|
  | Ingest bearer token | `auth.tokens[].token_env`, `.token_file` or `.token_sha256` |
  | Admin bearer token | `admin.auth_token_env` |
  | HMAC key for `hash` redaction | `redaction.hash_key_env` |
  | Backend auth headers | `exporters[].headers_from_env` (header → env var) |

  A referenced env var or file that is unset or empty fails startup.

## Sections

| Section | Hot reload | Notes |
|---|---|---|
| `receivers` | restart | endpoints, TLS, timeouts, `max_request_bytes` |
| `auth` | restart | tokens → tenants |
| `admin` | restart | metrics, health, pprof |
| `pipeline` | restart | queue bounds, workers, `retry_after` |
| `rate_limit` | **live** | limits, key mode, overrides |
| `redaction` | **live** | rules are recompiled and swapped atomically |
| `sampling` | **live** | probability, policies, floor, caps, `tick_interval` (applies at once) |
| `batch` | restart | |
| `exporters` | restart | |
| `log` | restart | |
| `shutdown_timeout` | restart | |

When the file changes, Tollgate parses and validates it, then applies the live sections. If
the file is invalid it logs the error and keeps the previous config
(`tollgate_config_reloads_total{result="failure"}`). Changes to restart-only sections are
logged as `config sections changed that require a restart`.

## Minimal production example

```yaml
receivers:
  grpc: {endpoint: 0.0.0.0:4317, tls: {cert_file: /tls/tls.crt, key_file: /tls/tls.key}}
  http: {endpoint: 0.0.0.0:4318, tls: {cert_file: /tls/tls.crt, key_file: /tls/tls.key}}
auth:
  enabled: true
  tokens:
    - {tenant: checkout, token_file: /secrets/checkout-token}
    - {tenant: search, token_file: /secrets/search-token}
admin:
  endpoint: 0.0.0.0:8888
  auth_token_env: TOLLGATE_ADMIN_TOKEN
rate_limit: {enabled: true, key: tenant, spans_per_second: 50000, burst: 100000}
redaction: {hash_key_env: TOLLGATE_HASH_KEY}
sampling: {probability: 0.05}
exporters:
  - name: causeway
    endpoint: https://causeway.internal:4318/v1/traces
    headers_from_env: {Authorization: CAUSEWAY_AUTH}
    disk_queue: {enabled: true, dir: /var/lib/tollgate/causeway}
```
