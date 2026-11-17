#!/usr/bin/env bash
# 12주차 자원 실험 3: DB pool P — 연결을 오래 쥐는 작업 하나가 다른 요청을 기다리게 한다
#
# ⚠ 이 스크립트는 backend를 P값마다 다시 만든다 (실행 이미지). 끝나면 .env의 값으로 다시 만든다.
#
# 5주차에는 P=4가 병목이 아니었다 (저장 하나 약 1ms). P=1 비교는 하지 않았다.
# 연결을 쥐는 시간이 짧으면 P=1이어도 차이가 거의 없다. 그래서 일부러 길게 쥔다:
#   JOB_DEBUG_COMMIT_DELAY_MS=2000 → 접수(INSERT)와 COMMIT 사이에 2초 쉰다 = 그동안 연결 하나를 transaction이 쥔다
#   (핵심 규칙 "transaction은 짧게"를 어기면 무슨 일이 생기나)
#
# 방법: P=4와 P=1에서 각각
#   1. Job A를 접수해 running으로 만든다 (A는 1초마다 checkpoint로 연결을 잠깐 쓴다)
#   2. Job B를 접수한다 → B의 transaction이 2초 동안 연결을 쥔다
#   3. 그 사이(0.3초 뒤)에 GET /jobs/A와 GET /ready의 응답 시간을 잰다
#   4. 그 2초 동안 A의 checkpoint가 timeout(500ms)됐는지 로그로 본다
# 기대: P=4 → GET은 몇 ms, checkpoint 정상 / P=1 → GET이 B의 COMMIT까지 약 1.7초 기다림, checkpoint timeout
# 전제: 빈 대기열, .env의 JOB_CHUNK_DELAY_MS=500
# 실행: 저장소 루트에서  backend/scripts/experiment-pool.sh   (약 1분)

source "$(dirname "$0")/lib.sh"

IMAGE_COMPOSE=(-f compose.yaml -f compose.image.yaml)
rows=()

# ms ELAPSED_SECONDS(소수) → 정수 ms
ms() { awk -v t="$1" 'BEGIN { printf "%d", t * 1000 }'; }

for p in 4 1; do
    step "P=$p: backend를 DB_MAX_CONNECTIONS=${p}, JOB_DEBUG_COMMIT_DELAY_MS=2000으로 다시 만든다"
    printf '  \033[33m$ DB_MAX_CONNECTIONS=%s JOB_DEBUG_COMMIT_DELAY_MS=2000 docker compose -f compose.yaml -f compose.image.yaml up -d --force-recreate backend\033[0m\n' "$p"
    DB_MAX_CONNECTIONS=$p JOB_DEBUG_COMMIT_DELAY_MS=2000 \
        docker compose "${IMAGE_COMPOSE[@]}" up -d --force-recreate backend >/dev/null 2>&1
    wait_ready 30
    expect "시작 전 running·queued 수" "$(db "SELECT COUNT(*) FROM jobs WHERE status IN ('running','queued','cancelling')")" 0

    info "A 접수 (이것도 COMMIT 전에 2초 쉰다)"
    post_job sample.log ERROR; A="$JOB_ID"
    wait_status "$A" running 5
    sleep 1

    SCENARIO_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    info "B 접수 (백그라운드) → B의 transaction이 2초 동안 연결을 쥔다"
    curl -s -o /dev/null -X POST "$BASE/jobs" -H 'content-type: application/json' \
        -d '{"file":"sample.log","contains":"ERROR"}' &
    sleep 0.3
    # 두 GET을 동시에 보낸다 (차례로 보내면 두 번째는 첫 번째가 기다린 뒤라 빨라 보인다)
    tg="$(mktemp)"; tr_="$(mktemp)"
    curl -s -o /dev/null -w '%{time_total}' "$BASE/jobs/$A" >"$tg" &
    curl -s -o /dev/null -w '%{time_total}' "$BASE/ready" >"$tr_" &
    wait
    get_t="$(cat "$tg")"; ready_t="$(cat "$tr_")"; rm -f "$tg" "$tr_"
    sleep 1
    cp_to="$(log_count "$(jid "$A").*checkpoint timed out")"
    info "GET /jobs/A $(ms "$get_t")ms, GET /ready $(ms "$ready_t")ms, 그동안 A의 checkpoint timeout ${cp_to}번"
    rows+=("$(printf 'P=%s | GET /jobs/A %5sms | GET /ready %5sms | A checkpoint timeout %s번' "$p" "$(ms "$get_t")" "$(ms "$ready_t")" "$cp_to")")

    info "정리: 이번에 만든 Job 취소"
    for id in $(db "SELECT CONCAT('job-',id) FROM jobs WHERE status IN ('running','queued')"); do
        req POST "/jobs/$id/cancel"
    done
    sleep 1
done

step "되돌리기: .env의 값으로 backend를 다시 만든다"
printf '  \033[33m$ docker compose -f compose.yaml -f compose.image.yaml up -d --force-recreate backend\033[0m\n'
docker compose "${IMAGE_COMPOSE[@]}" up -d --force-recreate backend >/dev/null 2>&1
wait_ready 30

step "결과 (B의 transaction이 연결 하나를 2초 쥐는 동안)"
printf '  %s\n' "${rows[@]}"

summary
