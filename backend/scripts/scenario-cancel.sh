#!/usr/bin/env bash
# 12주차 시나리오: 실행 중 취소 (6·7주차)
#
# 원인: running인 Job에 POST /jobs/{id}/cancel
# 기대:
#   HTTP  POST /jobs 202 → cancel 202 + status "cancelling" → GET이 cancelled
#   DB    status=cancelled, cancel_requested=1, version=2 (claim 1 + 최종 1. cancelling은 version을 올리지 않음)
#         진행량 0 < bytes < 824 (끝까지 읽지 않음), job_results 행 없음 (확정 결과가 아님)
#   로그  "cancel job" 1번 → "final state saved outcome=cancelled" 1번 (최종 상태는 한 번만)
#
# 전제: Job이 몇 초 걸려야 한다 (.env의 JOB_CHUNK_BYTES=50, JOB_CHUNK_DELAY_MS=500 → sample.log 약 8.5초)
# 실행: 저장소 루트에서  backend/scripts/scenario-cancel.sh

source "$(dirname "$0")/lib.sh"

step "0. 서버 준비 확인"
req GET /ready
expect "GET /ready" "$HTTP_CODE" 200

step "1. 접수"
post_job sample.log ERROR
expect "POST /jobs" "$HTTP_CODE" 202
info "job: $JOB_ID"

step "2. running이 되고 1초 더 진행"
wait_status "$JOB_ID" running 5
expect "status" "$(job_field "$JOB_ID" .status)" running
sleep 1

step "3. 취소 요청"
req POST "/jobs/$JOB_ID/cancel"
expect "POST cancel" "$HTTP_CODE" 202
expect "cancel 응답 status" "$(printf '%s' "$HTTP_BODY" | jq -r .status)" cancelling
info "(202 + cancelling = '요청을 받았다'. 아직 멈춘 것이 아니다)"

step "4. 실제로 멈출 때까지 기다림"
wait_status "$JOB_ID" cancelled 10
expect "GET status" "$(job_field "$JOB_ID" .status)" cancelled

step "5. DB 레코드"
sleep 1   # 늦게 오는 두 번째 확정이 있는지 보려고 잠깐 둔다
IFS=$'\t' read -r st cr ver bytes ec <<<"$(db "SELECT status, cancel_requested, version, bytes_read, IFNULL(error_code,'NULL') FROM jobs WHERE id=$(num "$JOB_ID")")"
expect "status" "$st" cancelled
expect "cancel_requested" "$cr" 1
expect "version (한 번만 확정)" "$ver" 2
expect "error_code" "$ec" NULL
expect_true "진행량 0 < $bytes < 824" "$bytes" -gt 0 -a "$bytes" -lt 824
expect "job_results 행" "$(db "SELECT COUNT(*) FROM job_results WHERE job_id=$(num "$JOB_ID")")" 0

step "6. 로그 (왜, 어떤 순서로)"
expect "'cancel job' 횟수" "$(log_count "cancel job.*job_id=$(jid "$JOB_ID")")" 1
expect "'final state saved' 횟수" "$(log_count "job_id=$(jid "$JOB_ID").*final state saved")" 1
expect "최종 outcome" "$(backend_logs | grep -E "job_id=$(jid "$JOB_ID").*final state saved" | sed -E 's/.*outcome=([a-z_]+).*/\1/')" cancelled
info "관련 로그:"
backend_logs | grep -E "$(jid "$JOB_ID")" | sed 's/^/    /'

summary
