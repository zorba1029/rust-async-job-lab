#!/usr/bin/env bash
# 12주차 자원 실험 2: 계산만 하는 Job에서는 N보다 CPU(thread)가 한계다
#
# ⚠ 이 스크립트는 backend를 설정마다 다시 만들고, 마지막 설정에서는 컨테이너 CPU를 1개로 제한한다(docker update).
#   끝나면 .env의 값으로 다시 만든다 (CPU 제한도 사라진다).
#
# 실험 1(experiment-concurrency)과의 차이: 청크마다 쉬지 않는다 (JOB_CHUNK_DELAY_MS=0, 64KB씩)
#   → Job이 기다리지 않고 줄 세기(계산)만 한다 → thread를 내놓을 일이 거의 없다
# 질문: worker thread 2개에서 N=1 → 2 → 4로 올리면 Job 4개를 처리하는 시간은 계속 줄어들까?
#       컨테이너 CPU를 1개로 줄이면?
# 방법: 큰 파일(기본 약 200MB)을 분석하는 Job 4개를 한꺼번에 넣고,
#       DB의 created_at·started_at·finished_at으로 전체 시간과 Job 하나의 평균 시간을 잰다.
# 전제: 빈 대기열, 실행 이미지
# 실행: 저장소 루트에서  backend/scripts/experiment-cpu.sh   (크기 바꾸기: BIG_MB=400 backend/scripts/experiment-cpu.sh)

source "$(dirname "$0")/lib.sh"

JOBS=4
BIG_MB="${BIG_MB:-200}"
BIG="big-${BIG_MB}mb.log"
IMAGE_COMPOSE=(-f compose.yaml -f compose.image.yaml)
rows=()

step "0. 큰 입력 파일 준비: backend/fixtures/$BIG (git에는 안 들어감)"
if [ ! -f "backend/fixtures/$BIG" ]; then
    tmp="$(mktemp)"
    for ((i = 0; i < 1270; i++)); do cat backend/fixtures/sample.log; done > "$tmp"   # 약 1MB
    for ((i = 0; i < BIG_MB; i++)); do cat "$tmp"; done > "backend/fixtures/$BIG"
    rm -f "$tmp"
fi
info "$(ls -lh "backend/fixtures/$BIG" | awk '{print $5}')"

# run_case 이름 N [cpus]
run_case() {
    local name="$1" n="$2" cpus="${3:-}"
    step "$name: N=$n${cpus:+, CPU ${cpus}개}"
    printf '  \033[33m$ MAX_RUNNING_JOBS=%s JOB_CHUNK_DELAY_MS=0 JOB_CHUNK_BYTES=65536 docker compose -f compose.yaml -f compose.image.yaml up -d --force-recreate backend\033[0m\n' "$n"
    MAX_RUNNING_JOBS=$n JOB_CHUNK_DELAY_MS=0 JOB_CHUNK_BYTES=65536 JOB_TIMEOUT_MS=300000 \
        docker compose "${IMAGE_COMPOSE[@]}" up -d --force-recreate backend >/dev/null 2>&1
    if [ -n "$cpus" ]; then
        printf '  \033[33m$ docker update --cpus %s <backend 컨테이너>\033[0m\n' "$cpus"
        docker update --cpus "$cpus" "$(docker compose ps -q backend)" >/dev/null
    fi
    wait_ready 30
    expect "시작 전 running·queued 수" "$(db "SELECT COUNT(*) FROM jobs WHERE status IN ('running','queued','cancelling')")" 0

    local ids=() list i
    for ((i = 1; i <= JOBS; i++)); do
        post_job "$BIG" ERROR
        ids+=("$(num "$JOB_ID")")
    done
    list="$(IFS=,; echo "${ids[*]}")"
    local start=$SECONDS
    while [ "$(db "SELECT COUNT(*) FROM jobs WHERE id IN ($list) AND status NOT IN ('queued','running')")" != "$JOBS" ]; do
        sleep 0.5
        if ((SECONDS - start > 300)); then info "(300초 넘음, 중단)"; break; fi
    done
    expect "${JOBS}개 모두 succeeded" "$(db "SELECT COUNT(*) FROM jobs WHERE id IN ($list) AND status='succeeded'")" "$JOBS"

    local total avg
    IFS=$'\t' read -r total avg <<<"$(db "SELECT
        ROUND(TIMESTAMPDIFF(MICROSECOND, MIN(created_at), MAX(finished_at)) / 1e6, 2),
        ROUND(AVG(TIMESTAMPDIFF(MICROSECOND, started_at, finished_at)) / 1e6, 2)
        FROM jobs WHERE id IN ($list)")"
    info "전체 ${total}s, Job 하나 평균 ${avg}s (id $list)"
    rows+=("$(printf '%-16s | 전체 %6ss | Job 하나 평균 %6ss' "$name" "$total" "$avg")")
}

run_case "N=1"          1
run_case "N=2"          2
run_case "N=4"          4
run_case "N=4, CPU 1개" 4 1

step "되돌리기: .env의 값으로 backend를 다시 만든다 (CPU 제한도 사라진다)"
printf '  \033[33m$ docker compose -f compose.yaml -f compose.image.yaml up -d --force-recreate backend\033[0m\n'
docker compose "${IMAGE_COMPOSE[@]}" up -d --force-recreate backend >/dev/null 2>&1
wait_ready 30

step "결과 (Job ${JOBS}개 × ${BIG_MB}MB, worker thread 2개)"
printf '  %s\n' "${rows[@]}"

summary
