#!/usr/bin/env bash
# 12주차 시나리오: 파일 오류와 task panic (2·4주차)
#
# 원인: 정상 Job A가 도는 동안, 없는 파일 Job B와 panic하는 Job C를 넣는다
# 기대:
#   HTTP  세 POST 모두 202 (접수는 파일을 열어 보지 않는다 — 실행할 때 안다)
#         GET: B failed/input_missing, C failed/task_panicked, A succeeded
#   DB    B·C failed + 각자의 error_code, version 2 (claim + 최종), job_results 없음
#         A succeeded, version 2, job_results 1행 (824B)
#   로그  B "final state saved" 1번 (Job task가 직접 기록)
#         C panic 메시지("debug panic for job-N") 1번 → "job panicked, marked failed" (Job task는 죽었고 Manager가 대신 기록)
#         A는 C의 panic 뒤에도 "final state saved outcome=succeeded" — 한 Job의 panic이 다른 Job·Manager를 멈추지 않는다
#
# 전제: 빈 대기열, .env의 JOB_CHUNK_DELAY_MS=500, JOB_DEBUG_PANIC_PATTERN=__panic__
#       MAX_RUNNING_JOBS=2 → A가 하나를 쓰고 B·C가 남은 하나를 차례로 쓴다
# 실행: 저장소 루트에서  backend/scripts/scenario-failure.sh

source "$(dirname "$0")/lib.sh"

step "0. 준비 확인"
req GET /ready
expect "GET /ready" "$HTTP_CODE" 200
expect "시작 전 running·queued·cancelling 수" \
    "$(db "SELECT COUNT(*) FROM jobs WHERE status IN ('running','queued','cancelling')")" 0

step "1. 접수: 정상 A, 없는 파일 B, panic C"
post_job sample.log ERROR;        A="$JOB_ID"; expect "POST A (정상)" "$HTTP_CODE" 202
post_job no-such-file.log ERROR;  B="$JOB_ID"; expect "POST B (없는 파일)" "$HTTP_CODE" 202
post_job sample.log __panic__;    C="$JOB_ID"; expect "POST C (panic)" "$HTTP_CODE" 202
info "A=$A  B=$B  C=$C"

step "2. B와 C는 금방 끝난다"
wait_status "$B" failed 5
wait_status "$C" failed 5
expect "B status/error_code" "$(job_field "$B" '"\(.status)/\(.error_code)"')" failed/input_missing
expect "C status/error_code" "$(job_field "$C" '"\(.status)/\(.error_code)"')" failed/task_panicked
expect "그때 A는 아직" "$(job_field "$A" .status)" running

step "3. A는 끝까지 간다"
wait_status "$A" succeeded 15
expect "A status" "$(job_field "$A" .status)" succeeded

step "4. DB"
for pair in "B:$B" "C:$C" "A:$A"; do
    name="${pair%%:*}"; id="${pair#*:}"
    IFS=$'\t' read -r st ver ec <<<"$(db "SELECT status, version, IFNULL(error_code,'NULL') FROM jobs WHERE id=$(num "$id")")"
    info "$name: $st v$ver $ec"
    expect "$name version (한 번만 확정)" "$ver" 2
done
expect "B·C job_results 행" "$(db "SELECT COUNT(*) FROM job_results WHERE job_id IN ($(num "$B"),$(num "$C"))")" 0
expect "A job_results bytes" "$(db "SELECT bytes_read FROM job_results WHERE job_id=$(num "$A")")" 824

step "5. 로그"
expect "B 'final state saved'" "$(log_count "job_id=$(jid "$B").*final state saved")" 1
# panic 메시지는 두 줄: "thread '…' panicked at src/manager.rs:…:" 다음 줄에 "debug panic for job-N"
expect "C panic 메시지" "$(log_count "debug panic for $C\$")" 1
expect "C 'job panicked, marked failed'" "$(log_count "job panicked, marked failed.*$(jid "$C")|$(jid "$C").*job panicked, marked failed")" 1
expect "A outcome" "$(backend_logs | grep -E "job_id=$(jid "$A").*final state saved" | sed -E 's/.*outcome=([a-z_]+).*/\1/')" succeeded
info "관련 로그:"
backend_logs | grep -E "$(jid "$A")|$(jid "$B")|$(jid "$C")|debug panic|panicked" | grep -v 'uri=/jobs/' | sed 's/^/    /'

summary
