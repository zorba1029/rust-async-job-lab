#!/usr/bin/env bash
# 12주차 시나리오: 실행 중 DB 장애 (8주차)
#
# ⚠ 이 스크립트는 mysql 컨테이너를 멈췄다가(stop) 다시 띄운다(start). backend는 건드리지 않는다.
#
# 원인: Job A가 도는 중에 docker compose stop mysql → 몇 초 뒤 start mysql
# 기대:
#   HTTP  DB가 없는 동안: /health 200 (프로세스는 살아 있음), /ready 503, POST /jobs 503 database_unavailable
#         DB가 돌아온 뒤: A는 succeeded
#   DB    A succeeded, version 2, job_results 824B. 장애 중 POST는 행을 남기지 않음
#   로그  A의 checkpoint 실패(timed out 또는 save failed)가 1번 이상 — 분석은 멈추지 않고 계속
#         A "final state saved outcome=succeeded" 1번 (최종 저장은 재시도 예산 10초 안에서 다시 시도)
#
# 전제: 빈 대기열, .env의 JOB_CHUNK_DELAY_MS=500 (A가 약 8.5초)
# 실행: 저장소 루트에서  backend/scripts/scenario-db-outage.sh

source "$(dirname "$0")/lib.sh"

step "0. 준비 확인"
req GET /ready
expect "GET /ready" "$HTTP_CODE" 200
expect "시작 전 running·queued·cancelling 수" \
    "$(db "SELECT COUNT(*) FROM jobs WHERE status IN ('running','queued','cancelling')")" 0

step "1. A 접수, running이 되고 1초"
post_job sample.log ERROR; A="$JOB_ID"
expect "POST A" "$HTTP_CODE" 202
wait_status "$A" running 5
sleep 1
info "A=$A"

step "2. DB를 멈춘다"
docker_do stop mysql
req GET /health;  expect "GET /health (프로세스는 살아 있음)" "$HTTP_CODE" 200
req GET /ready;   expect "GET /ready (DB 없음)" "$HTTP_CODE" 503
req POST /jobs '{"file":"sample.log","contains":"ERROR"}'
expect "POST /jobs (DB 없음)" "$HTTP_CODE" 503
expect "error" "$(printf '%s' "$HTTP_BODY" | jq -r .error)" database_unavailable
info "(그동안 A는 파일을 계속 읽는다. checkpoint만 실패한다)"
sleep 2

step "3. DB를 다시 띄운다"
docker_do start mysql
wait_ready 30
req GET /ready;   expect "GET /ready (DB 복구)" "$HTTP_CODE" 200

step "4. A는 끝까지 간다"
wait_status "$A" succeeded 20
expect "A status" "$(job_field "$A" .status)" succeeded

step "5. DB"
IFS=$'\t' read -r st ver <<<"$(db "SELECT status, version FROM jobs WHERE id=$(num "$A")")"
expect "A status" "$st" succeeded
expect "A version (한 번만 확정)" "$ver" 2
expect "A job_results bytes" "$(db "SELECT bytes_read FROM job_results WHERE job_id=$(num "$A")")" 824
expect "장애 중 POST가 남긴 행" "$(db "SELECT COUNT(*) FROM jobs WHERE id > $(num "$A")")" 0

step "6. 로그"
cp_fail="$(log_count "$(jid "$A").*checkpoint (timed out|save failed)")"
expect_true "A checkpoint 실패 ${cp_fail}번 ≥ 1" "$cp_fail" -ge 1
info "A 최종 저장 재시도: $(log_count "$(jid "$A").*final save failed, retrying")번 (DB가 언제 돌아왔느냐에 따라 0번일 수도 있다)"
expect "A 'final state saved'" "$(log_count "job_id=$(jid "$A").*final state saved")" 1
expect "A outcome" "$(backend_logs | grep -E "job_id=$(jid "$A").*final state saved" | sed -E 's/.*outcome=([a-z_]+).*/\1/')" succeeded
info "관련 로그 (A, 그리고 경고):"
backend_logs | grep -E "$(jid "$A")| WARN | ERROR " | grep -v 'uri=/jobs/' | sed 's/^/    /'

summary
