#!/usr/bin/env bash
# 12주차 시나리오: 포화 (5주차)
#
# 원인: 실행 N=2, 대기 Q=8이 다 찬 상태에서 POST를 하나 더
# 기대:
#   HTTP  처음 10개는 202, 11번째는 503 + {"error":"queue_full"}
#   DB    거절된 요청은 행을 남기지 않는다 → running 2, queued 8, 이번 시나리오의 행은 10개뿐
#         (Manager가 queued 수를 세고 Q 이상이면 INSERT 없이 QueueFull — manager.rs admit)
#   로그  "job admitted" 10번, "job started"의 running= 값은 2를 넘지 않음, 11번째 POST는 status=503
#
# 전제: 시작할 때 running·queued·cancelling Job이 없어야 한다 (숫자를 정확히 맞추려고)
#       Job이 몇 초 걸려야 한다 (.env의 JOB_CHUNK_DELAY_MS=500)
#       MAX_RUNNING_JOBS=2, MAX_QUEUED_JOBS=8 (기본값)
# 끝나면: 만든 Job 10개를 cancel API로 정리한다 (다음 시나리오가 빈 상태에서 시작하도록)
# 실행: 저장소 루트에서  backend/scripts/scenario-saturation.sh

source "$(dirname "$0")/lib.sh"

N=2
Q=8

step "0. 준비 확인: 서버, 빈 대기열"
req GET /ready
expect "GET /ready" "$HTTP_CODE" 200
expect "시작 전 running·queued·cancelling 수" \
    "$(db "SELECT COUNT(*) FROM jobs WHERE status IN ('running','queued','cancelling')")" 0

step "1. N + Q = $((N + Q))개를 하나씩 접수 (202를 받고 다음 것을 보낸다)"
IDS=()
codes=""
for ((i = 1; i <= N + Q; i++)); do
    post_job sample.log ERROR
    codes="$codes $HTTP_CODE"
    [ -n "$JOB_ID" ] && IDS+=("$JOB_ID")
done
info "응답 코드:$codes"
info "job: ${IDS[*]}"
expect "202 개수" "$(tr ' ' '\n' <<<"$codes" | grep -c '^202$')" $((N + Q))

step "2. 하나 더 → 거절되어야 한다"
sleep 0.5   # 마지막 접수 뒤 Manager가 claim까지 마치도록 잠깐
post_job sample.log ERROR
expect "11번째 POST" "$HTTP_CODE" 503
expect "error" "$(printf '%s' "$HTTP_BODY" | jq -r .error)" queue_full
expect "job_id 없음" "${JOB_ID:-없음}" 없음

step "3. DB: 거절된 요청은 흔적이 없다"
expect "running 수" "$(db "SELECT COUNT(*) FROM jobs WHERE status='running'")" $N
expect "queued 수" "$(db "SELECT COUNT(*) FROM jobs WHERE status='queued'")" $Q
expect "시나리오 시작 뒤 생긴 행" \
    "$(db "SELECT COUNT(*) FROM jobs WHERE id >= ${IDS[0]#job-}")" $((N + Q))

step "4. 로그"
expect "'job admitted' 횟수" "$(log_count "job admitted")" $((N + Q))
max_running="$(backend_logs | grep "job started" | sed -E 's/.*running=([0-9]+).*/\1/' | sort -n | tail -1)"
expect_true "job started의 running 최댓값 ${max_running:-?} ≤ $N" "${max_running:-99}" -le $N
expect "POST status=503 횟수" "$(log_count 'method=POST uri=/jobs .*status=503')" 1
info "응답 로그 (POST만):"
backend_logs | grep 'method=POST uri=/jobs ' | sed -E 's/.*(status=[0-9]+).*/    \1/' | uniq -c

step "5. 정리: 만든 Job 취소"
for id in "${IDS[@]}"; do
    req POST "/jobs/$id/cancel"
done
sleep 1
info "남은 running·queued·cancelling: $(db "SELECT COUNT(*) FROM jobs WHERE status IN ('running','queued','cancelling')")"

summary
