#!/usr/bin/env bash
# Step-load Tollgate with telemetrygen and report where rejections begin.
#
# Usage:
#   TOLLGATE_TOKEN=... bench/load.sh [grpc-endpoint] [admin-url]
#
# Start Tollgate separately with the core count under test, e.g.
#   GOMAXPROCS=1 ./bin/tollgate -config bench/tollgate-bench.yaml
#
# Requires: telemetrygen (go install github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen@latest), curl, awk.
set -euo pipefail

ENDPOINT="${1:-127.0.0.1:4317}"
ADMIN="${2:-http://127.0.0.1:8888}"
DURATION="${DURATION:-30s}"
WORKERS="${WORKERS:-8}"
RATES="${RATES:-1000 2000 4000 8000 16000 32000}" # traces/s across all workers
CHILD_SPANS="${CHILD_SPANS:-4}"                     # spans per trace = CHILD_SPANS + 1

metric() { # metric <name-regex> → summed value
  curl -fsS "${ADMIN}/metrics" | awk -v re="^tollgate_$1" '$0 ~ re {s += $NF} END {printf "%d", s}'
}

header=()
if [[ -n "${TOLLGATE_TOKEN:-}" ]]; then
  header=(--otlp-header "Authorization=\"Bearer ${TOLLGATE_TOKEN}\"")
fi

printf "%-10s %-14s %-14s %-10s %-10s\n" "traces/s" "spans/s(sent)" "spans/s(acc)" "rejected" "rss_mb"
for rate in ${RATES}; do
  acc0=$(metric 'receiver_spans_accepted_total')
  rej0=$(metric 'receiver_spans_rejected_total')
  per_worker=$((rate / WORKERS))
  telemetrygen traces --otlp-insecure --otlp-endpoint "${ENDPOINT}" "${header[@]}" \
    --rate "${per_worker}" --workers "${WORKERS}" --duration "${DURATION}" \
    --child-spans "${CHILD_SPANS}" >/dev/null 2>&1 || true
  sleep 2
  acc1=$(metric 'receiver_spans_accepted_total')
  rej1=$(metric 'receiver_spans_rejected_total')
  rss=$(curl -fsS "${ADMIN}/metrics" | awk '/^process_resident_memory_bytes/ {printf "%d", $NF/1048576}')
  secs=${DURATION%s}
  printf "%-10s %-14s %-14s %-10s %-10s\n" "${rate}" "$((rate * (CHILD_SPANS + 1)))" \
    "$(((acc1 - acc0) / secs))" "$((rej1 - rej0))" "${rss:-?}"
done
