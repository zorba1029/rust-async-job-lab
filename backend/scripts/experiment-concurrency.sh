#!/usr/bin/env bash
# 12주차 자원 실험 1: 실행 Job 수 N과 worker thread 수 W는 별개다
#
# ⚠ 이 스크립트는 backend를 N값마다 다시 만든다 (실행 이미지, compose.image.yaml). 끝나면 .env의 값으로 되돌린다.
#
# 질문: worker thread는 2개(main.rs worker_threads = 2)인데 N=4로 올리면 Job 4개가 동시에 돌까?
# 방법: N=2, N=4에서 각각 Job 8개를 한꺼번에 넣고, 모두 succeeded가 될 때까지 걸린 시간과
#       동시에 running이었던 최대 수, 로그에 나온 worker thread 종류를 잰다.
# 전제: 빈 대기열, .env의 JOB_CHUNK_DELAY_MS=500 (Job 하나 약 8.5초. 대부분 sleep으로 기다리는 시간)
# 실행: 저장소 루트에서  backend/scripts/experiment-concurrency.sh   (약 1분 30초)

source "$(dirname "$0")/lib.sh"

JOBS=8
IMAGE_COMPOSE=(-f compose.yaml -f compose.image.yaml)
rows=()

for n in 2 4; do
    step "N=$n: backend를 MAX_RUNNING_JOBS=${n}으로 다시 만든다"
    printf '  \033[33m$ MAX_RUNNING_JOBS=%s docker compose -f compose.yaml -f compose.image.yaml up -d backend\033[0m\n' "$n"
    MAX_RUNNING_JOBS=$n docker compose "${IMAGE_COMPOSE[@]}" up -d backend >/dev/null 2>&1
    wait_ready 30
    expect "시작 전 running·queued 수" "$(db "SELECT COUNT(*) FROM jobs WHERE status IN ('running','queued','cancelling')")" 0

    SCENARIO_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"   # 이번 N의 로그만 보도록
    ids=()
    start=$SECONDS
    for ((i = 1; i <= JOBS; i++)); do
        post_job sample.log ERROR
        ids+=("$(num "$JOB_ID")")
    done
    list="$(IFS=,; echo "${ids[*]}")"
    info "Job ${JOBS}개 접수: id $list"

    while [ "$(db "SELECT COUNT(*) FROM jobs WHERE id IN ($list) AND status='succeeded'")" != "$JOBS" ]; do
        sleep 0.5
        if ((SECONDS - start > 60)); then info "(60초 넘음, 중단)"; break; fi
    done
    elapsed=$((SECONDS - start))

    max_running="$(backend_logs | grep "job started" | sed -E 's/.*running=([0-9]+).*/\1/' | sort -n | tail -1)"
    threads="$(backend_logs | grep -E "job_id=job-($(echo "$list" | tr , '|'))[ }:]" | grep -oE 'ThreadId\([0-9]+\)' | sort -u | tr '\n' ' ')"
    info "걸린 시간 ${elapsed}s, 동시에 running 최대 ${max_running}, Job 로그가 찍힌 thread: $threads"
    expect "N=$n 동시 running 최대" "$max_running" "$n"
    rows+=("N=$n | ${elapsed}s | 최대 running ${max_running} | $threads")
done

step "되돌리기: .env의 값으로 backend를 다시 만든다"
printf '  \033[33m$ docker compose -f compose.yaml -f compose.image.yaml up -d backend\033[0m\n'
docker compose "${IMAGE_COMPOSE[@]}" up -d backend >/dev/null 2>&1
wait_ready 30

step "결과 (Job ${JOBS}개, 하나 약 8.5초, worker thread 2개)"
printf '  %s\n' "${rows[@]}"

summary
