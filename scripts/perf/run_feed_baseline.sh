#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RESULT_DIR="${RESULT_DIR:?set RESULT_DIR outside the repository}"
TEST_NAME="${TEST_NAME:?set TEST_NAME}"
SCENE="${SCENE:?set SCENE}"
VUS="${VUS:-20}"
DURATION="${DURATION:-20s}"
ITERATIONS="${ITERATIONS:-0}"
BASE_URL="${BASE_URL:-http://host.docker.internal:8080}"
API_METRICS_URL="${API_METRICS_URL:-http://127.0.0.1:8080/metrics}"
PROMETHEUS_URL="${PROMETHEUS_URL:-http://127.0.0.1:9090}"

mkdir -p "${RESULT_DIR}/${TEST_NAME}"
TEST_DIR="${RESULT_DIR}/${TEST_NAME}"

prometheus_snapshot() {
  curl -fsSG "${PROMETHEUS_URL}/api/v1/query" \
    --data-urlencode 'query=sum by (area, result) (pulsefeed_feed_cache_requests_total)' \
    >"$1"
}

prometheus_snapshot "${TEST_DIR}/prometheus-before.json"
curl -fsS "${API_METRICS_URL}" >"${TEST_DIR}/api-metrics-before.prom"

run_k6() {
  local -a args=(
    run
    --summary-export "/results/${TEST_NAME}/k6-summary.json"
    -e "SCENE=${SCENE}"
    -e "VUS=${VUS}"
    -e "DURATION=${DURATION}"
    -e "ITERATIONS=${ITERATIONS}"
    -e "BASE_URL=${BASE_URL}"
  )
  if [[ "${SCENE}" == "following" ]]; then
    args+=( -e "PERF_ACCOUNT=${PERF_ACCOUNT:?set PERF_ACCOUNT for following}" )
    args+=( -e "PERF_PASSWORD=${PERF_PASSWORD:?set PERF_PASSWORD for following}" )
  fi
  docker run --rm \
    -v "${ROOT_DIR}/scripts/perf:/scripts:ro" \
    -v "${RESULT_DIR}:/results" \
    grafana/k6:latest "${args[@]}" /scripts/feed_baseline.js
}

run_k6 >"${TEST_DIR}/k6-output.txt" 2>&1 &
k6_pid=$!
while kill -0 "$k6_pid" 2>/dev/null; do
  date -u +%Y-%m-%dT%H:%M:%SZ | tr -d '\n' >>"${TEST_DIR}/container-stats.csv"
  docker stats --no-stream --format ',{{.Name}},{{.CPUPerc}},{{.MemUsage}}' pulsefeed-mysql pulsefeed-redis >>"${TEST_DIR}/container-stats.csv" 2>/dev/null || true
  sleep 1
done
wait "$k6_pid"

prometheus_snapshot "${TEST_DIR}/prometheus-after.json"
curl -fsS "${API_METRICS_URL}" >"${TEST_DIR}/api-metrics-after.prom"
printf 'scene=%s\nvus=%s\nduration=%s\niterations=%s\n' "$SCENE" "$VUS" "$DURATION" "$ITERATIONS" >"${TEST_DIR}/scenario.env"
