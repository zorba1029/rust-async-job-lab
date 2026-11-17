#!/usr/bin/env bash
# 12주차 시나리오: 정상 종료와 강제 종료, 그리고 재시작 복구 (9·10·11주차)
#
# ⚠ 이 스크립트는 backend 컨테이너를 두 번 멈추고(stop, kill) 두 번 다시 띄운다(start). mysql은 건드리지 않는다.
# ⚠ 실행 이미지(compose.image.yaml)로 떠 있어야 한다. 개발 compose는 PID 1이 sh라 stop의 SIGTERM이 앱에 안 닿는다.
#
# 1부 정상 종료: A·B running + C queued에서 docker compose stop backend (SIGTERM, 20초까지 기다림)
#   HTTP  유예 중 POST /jobs 503 shutting_down, /ready 503
#   DB    A·B failed/shutdown (멈춘 순간의 진행량), C queued 그대로
#   로그  SIGTERM received → grace period over → bye, 종료 코드 0
# 2부 재시작: docker compose start backend
#   로그  recovery done interrupted=0 … queued=1 (정상 종료였으니 정리할 running 없음) → C 실행 → succeeded
# 3부 강제 종료: D running에서 docker compose kill backend (SIGKILL)
#   로그  bye 없음, 종료 코드 137. DB에 D는 running으로 남음
#   재시작 → recovery interrupted=["D"] → D failed/process_interrupted (마지막 checkpoint 진행량)
#
# 전제: 빈 대기열, .env의 JOB_CHUNK_DELAY_MS=500, SHUTDOWN_GRACE_MS=5000(기본), MAX_RUNNING_JOBS=2
# 실행: 저장소 루트에서  backend/scripts/scenario-shutdown.sh   (약 50초)

source "$(dirname "$0")/lib.sh"

step "0. 준비 확인"
if ! backend_is_pid1; then
    info "backend의 PID 1이 앱이 아닙니다. 실행 이미지로 띄운 뒤 다시 실행하세요:"
    info "  docker compose -f compose.yaml -f compose.image.yaml up -d --build"
    exit 1
fi
expect "backend PID 1" "앱" "앱"
req GET /ready
expect "GET /ready" "$HTTP_CODE" 200
expect "시작 전 running·queued·cancelling 수" \
    "$(db "SELECT COUNT(*) FROM jobs WHERE status IN ('running','queued','cancelling')")" 0

# ---------------------------------------------------------------- 1부
step "1부-1. A·B는 running, C는 queued"
post_job sample.log ERROR; A="$JOB_ID"
post_job sample.log ERROR; B="$JOB_ID"
post_job sample.log ERROR; C="$JOB_ID"
wait_status "$A" running 5; wait_status "$B" running 5
expect "C status" "$(job_field "$C" .status)" queued
info "A=$A  B=$B  C=$C"
sleep 1

step "1부-2. 정상 종료 요청 (SIGTERM). 유예 동안 문이 닫혔는지 본다"
printf '  \033[33m$ docker compose stop backend   (백그라운드)\033[0m\n'
docker compose stop backend >/dev/null 2>&1 &
STOP_PID=$!
sleep 1
req POST /jobs '{"file":"sample.log","contains":"ERROR"}'
expect "유예 중 POST /jobs" "$HTTP_CODE" 503
expect "error" "$(printf '%s' "$HTTP_BODY" | jq -r .error)" shutting_down
req GET /ready
expect "유예 중 GET /ready" "$HTTP_CODE" 503
wait "$STOP_PID"
expect "종료 코드 (스스로 끝남)" "$(exit_code backend)" 0

step "1부-3. DB"
for id in "$A" "$B"; do
    IFS=$'\t' read -r st ec bytes <<<"$(db "SELECT status, IFNULL(error_code,'NULL'), bytes_read FROM jobs WHERE id=$(num "$id")")"
    expect "$id status/error_code" "$st/$ec" failed/shutdown
    info "$id 진행량 ${bytes}B (멈춘 순간의 값)"
done
expect "$C status" "$(db "SELECT status FROM jobs WHERE id=$(num "$C")")" queued

step "1부-4. 로그"
expect "'SIGTERM received'" "$(log_count "SIGTERM received")" 1
expect "'grace period over'" "$(log_count "grace period over")" 1
expect "'bye'" "$(log_count " bye$")" 1

# ---------------------------------------------------------------- 2부
step "2부. 다시 띄운다 → C가 이어서 실행된다"
docker_do start backend
wait_ready 30
expect "복구 로그" "$(log_count "recovery done interrupted=0 cancelled=0 queued=1")" 1
wait_status "$C" succeeded 20
expect "C status" "$(job_field "$C" .status)" succeeded

# ---------------------------------------------------------------- 3부
step "3부-1. D가 도는 중에 강제 종료 (SIGKILL)"
post_job sample.log ERROR; D="$JOB_ID"
wait_status "$D" running 5
sleep 2
info "D=$D"
docker_do kill backend
expect "종료 코드 (SIGKILL = 128 + 9)" "$(exit_code backend)" 137
expect "'bye' (여전히 1부의 1번뿐)" "$(log_count " bye$")" 1
expect "$D DB status (주인 없는 running)" "$(db "SELECT status FROM jobs WHERE id=$(num "$D")")" running

step "3부-2. 다시 띄운다 → 복구가 D를 정리한다"
docker_do start backend
wait_ready 30
expect "복구 로그" "$(log_count "interrupted jobs marked failed.*interrupted=\[\"$D\"\]")" 1
IFS=$'\t' read -r st ec bytes <<<"$(db "SELECT status, IFNULL(error_code,'NULL'), bytes_read FROM jobs WHERE id=$(num "$D")")"
expect "$D status/error_code" "$st/$ec" failed/process_interrupted
info "$D 진행량 ${bytes}B (마지막 checkpoint 값)"

step "정리 비교"
db "SELECT CONCAT('job-',id), status, IFNULL(error_code,''), bytes_read FROM jobs WHERE id IN ($(num "$A"),$(num "$B"),$(num "$C"),$(num "$D")) ORDER BY id" | sed 's/^/    /'

summary
