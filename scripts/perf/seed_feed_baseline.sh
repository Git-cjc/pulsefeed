#!/usr/bin/env bash
set -euo pipefail

# 仅通过公开 API 写入带唯一前缀的压测数据；不直接操作 MySQL、Redis 或 Docker Volume。
API_BASE_URL="${API_BASE_URL:-http://127.0.0.1:8080}"
PERF_PREFIX="${PERF_PREFIX:?set PERF_PREFIX to a unique value}"
PERF_PASSWORD="${PERF_PASSWORD:?set PERF_PASSWORD}"
VIDEOS_PER_AUTHOR="${VIDEOS_PER_AUTHOR:-20}"
PERF_OUTPUT="${PERF_OUTPUT:-/private/tmp/pulsefeed-feed-baseline-data.json}"

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "required command not found: $1" >&2
    exit 1
  }
}

require_command curl
require_command jq

register_user() {
  local account="$1"
  local nickname="$2"
  local response
  response="$(curl -fsS -X POST "${API_BASE_URL}/api/users" \
    -H 'Content-Type: application/json' \
    --data "$(jq -nc --arg account "$account" --arg password "$PERF_PASSWORD" --arg nickname "$nickname" '{account: $account, password: $password, nickname: $nickname}')")"
  jq -r '.id' <<<"$response"
}

login_user() {
  local account="$1"
  curl -fsS -X POST "${API_BASE_URL}/api/sessions" \
    -H 'Content-Type: application/json' \
    --data "$(jq -nc --arg account "$account" --arg password "$PERF_PASSWORD" '{account: $account, password: $password}')" |
    jq -r '.access_token'
}

create_video() {
  local token="$1"
  local author_label="$2"
  local sequence="$3"
  curl -fsS -X POST "${API_BASE_URL}/api/videos" \
    -H 'Content-Type: application/json' \
    -H "Authorization: Bearer ${token}" \
    -H "Idempotency-Key: ${PERF_PREFIX}-${author_label}-${sequence}" \
    --data "$(jq -nc \
      --arg title "baseline-${PERF_PREFIX}-${author_label}-${sequence}" \
      --arg description 'isolated feed baseline fixture' \
      --arg media_url 'https://example.invalid/perf.mp4' \
      --arg cover_url 'https://example.invalid/perf.jpg' \
      '{title: $title, description: $description, media_url: $media_url, cover_url: $cover_url}')" |
    jq -r '.id'
}

follow_author() {
  local viewer_token="$1"
  local author_id="$2"
  curl -fsS -X PUT "${API_BASE_URL}/api/users/me/following/${author_id}" \
    -H "Authorization: Bearer ${viewer_token}" \
    -H "Idempotency-Key: ${PERF_PREFIX}-follow-${author_id}" >/dev/null
}

viewer_account="${PERF_PREFIX}-viewer"
viewer_id="$(register_user "$viewer_account" 'baseline viewer')"
viewer_token="$(login_user "$viewer_account")"

author_ids=()
video_ids=()
for author_label in author-a author-b author-c; do
  account="${PERF_PREFIX}-${author_label}"
  author_id="$(register_user "$account" "baseline ${author_label}")"
  author_token="$(login_user "$account")"
  author_ids+=("$author_id")
  follow_author "$viewer_token" "$author_id"

  for sequence in $(seq 1 "$VIDEOS_PER_AUTHOR"); do
    video_ids+=("$(create_video "$author_token" "$author_label" "$sequence")")
  done
done

# 热榜需要真实互动事件。只对部分样本点赞，避免无关的大量写入。
for video_id in "${video_ids[@]:0:12}"; do
  curl -fsS -X PUT "${API_BASE_URL}/api/videos/${video_id}/like" \
    -H "Authorization: Bearer ${viewer_token}" \
    -H "Idempotency-Key: ${PERF_PREFIX}-like-${video_id}" >/dev/null
done

jq -n \
  --arg prefix "$PERF_PREFIX" \
  --arg viewer_account "$viewer_account" \
  --argjson viewer_id "$viewer_id" \
  --argjson author_ids "$(printf '%s\n' "${author_ids[@]}" | jq -R . | jq -s .)" \
  --argjson video_ids "$(printf '%s\n' "${video_ids[@]}" | jq -R . | jq -s .)" \
  '{prefix: $prefix, viewer_account: $viewer_account, viewer_id: $viewer_id, author_ids: $author_ids, video_ids: $video_ids}' >"$PERF_OUTPUT"

printf 'seeded %s videos for prefix %s; manifest: %s\n' "${#video_ids[@]}" "$PERF_PREFIX" "$PERF_OUTPUT"
