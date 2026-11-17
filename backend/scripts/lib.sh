# 12주차: 통합 시나리오 공통 도구. 시나리오 스크립트가 `source`해서 쓴다.
#
# 판정 원칙: "에러가 없나"가 아니라 "미리 적은 기대값이 세 증거에 모두 나왔나"
#   HTTP 응답  — 서버가 요청을 어떻게 받았나 (202는 접수일 뿐 결과가 아니다)
#   DB 레코드  — 무엇이 확정됐나 (기준)
#   로그       — 왜, 어떤 순서로
#
# 필요한 것: curl, jq, docker compose (스택은 직접 띄워 둔다. 스크립트는 띄우거나 멈추지 않는다)

set -u

# 저장소 루트에서 실행되게 한다 (docker compose가 compose.yaml·.env를 찾도록)
cd "$(dirname "${BASH_SOURCE[0]}")/../.." || exit 1

BASE="${BASE:-http://localhost:3000}"
FAILS=0
CHECKS=0

# 시나리오 시작 시각. 로그는 이 뒤의 것만 본다.
SCENARIO_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# ---------- 출력 ----------

step() { printf '\n\033[1m▶ %s\033[0m\n' "$*"; }
info() { printf '  %s\n' "$*"; }

# ---------- HTTP ----------

# req METHOD PATH [JSON]
#   결과: HTTP_CODE, HTTP_BODY (전역 변수). 서브셸($(...))로 부르지 말 것 — 변수가 사라진다.
req() {
    local method="$1" path="$2" body="${3:-}" out
    if [ -n "$body" ]; then
        out="$(curl -s -w $'\n%{http_code}' -X "$method" "$BASE$path" \
            -H 'content-type: application/json' -d "$body")"
    else
        out="$(curl -s -w $'\n%{http_code}' -X "$method" "$BASE$path")"
    fi
    HTTP_CODE="${out##*$'\n'}"
    HTTP_BODY="${out%$'\n'*}"
}

# post_job FILE CONTAINS → HTTP_CODE, HTTP_BODY, JOB_ID
post_job() {
    req POST /jobs "{\"file\":\"$1\",\"contains\":\"$2\"}"
    JOB_ID="$(printf '%s' "$HTTP_BODY" | jq -r '.job_id // empty' 2>/dev/null)"
}

# job_field ID JQ식 → 현재 GET 결과에서 값 하나
job_field() {
    curl -s "$BASE/jobs/$1" | jq -r "$2"
}

# wait_status ID STATUS [초] → 그 상태가 될 때까지 0.2초마다 GET. 시간 안에 안 되면 1
wait_status() {
    local id="$1" want="$2" secs="${3:-10}" now i
    for ((i = 0; i < secs * 5; i++)); do
        now="$(job_field "$id" .status)"
        [ "$now" = "$want" ] && return 0
        sleep 0.2
    done
    info "(wait_status: ${id}가 ${secs}초 안에 ${want}가 되지 않음, 마지막 상태 $now)"
    return 1
}

# ---------- DB ----------

# db "SQL" → 탭으로 구분된 결과 (머리글 없음). 계정은 mysql 컨테이너의 환경 변수를 쓴다.
db() {
    docker compose exec -T mysql sh -c \
        'mysql -N -B -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" 2>/dev/null' <<<"$1"
}

# 외부 id(job-123) → DB id(123)
num() { printf '%s' "${1#job-}"; }

# ---------- 로그 ----------

# backend_logs → 시나리오 시작 뒤의 backend 로그 (색·접두어 없이)
backend_logs() {
    docker compose logs --no-color --no-log-prefix --since "$SCENARIO_START" backend 2>/dev/null
}

# log_count 정규식 → 시나리오 시작 뒤 그 줄이 몇 번 나왔나
log_count() {
    backend_logs | grep -cE "$1"
}

# job id가 들어간 로그를 고를 때: job-99가 job-990에 걸리지 않게 뒤를 막는다
jid() { printf '%s[ }:]' "$1"; }

# ---------- 컨테이너 (12주차 DB 장애·종료 시나리오만 사용) ----------
# 이 함수들은 컨테이너를 멈추거나 다시 띄운다. 부를 때마다 무엇을 하는지 화면에 찍는다.

docker_do() {
    printf '  \033[33m$ docker compose %s\033[0m\n' "$*"
    docker compose "$@" >/dev/null 2>&1
}

# wait_ready [초] → GET /ready가 200이 될 때까지 (backend 재시작, DB 복구 뒤)
wait_ready() {
    local secs="${1:-30}" i code
    for ((i = 0; i < secs * 5; i++)); do
        code="$(curl -s -o /dev/null -w '%{http_code}' "$BASE/ready")"
        [ "$code" = 200 ] && return 0
        sleep 0.2
    done
    info "(wait_ready: ${secs}초 안에 /ready 200이 안 됨, 마지막 $code)"
    return 1
}

# exit_code SERVICE → 멈춘 컨테이너의 종료 코드 (0 = 스스로 정상 종료, 137 = SIGKILL)
exit_code() {
    docker inspect -f '{{.State.ExitCode}}' "$(docker compose ps -a -q "$1")"
}

# backend의 PID 1이 앱인지 (11주차 실행 이미지). 개발 compose면 PID 1이 sh라 SIGTERM이 앱에 안 닿는다.
backend_is_pid1() {
    docker compose exec -T backend cat /proc/1/cmdline 2>/dev/null | tr '\0' ' ' | grep -q '^/app/async-job-lab'
}

# ---------- 판정 ----------

# expect 이름 실제값 기대값
expect() {
    CHECKS=$((CHECKS + 1))
    if [ "$2" = "$3" ]; then
        printf '  \033[32m✔\033[0m %s = %s\n' "$1" "$2"
    else
        printf '  \033[31m✘\033[0m %s = %s (기대: %s)\n' "$1" "$2" "$3"
        FAILS=$((FAILS + 1))
    fi
}

# expect_true 이름 조건식(test 문법)  예: expect_true "진행량 < 824" "$b" -lt 824
expect_true() {
    local name="$1"; shift
    CHECKS=$((CHECKS + 1))
    if [ "$@" ]; then
        printf '  \033[32m✔\033[0m %s\n' "$name"
    else
        printf '  \033[31m✘\033[0m %s (값: %s)\n' "$name" "$*"
        FAILS=$((FAILS + 1))
    fi
}

# 끝에서 부른다. 하나라도 틀리면 종료 코드 1
summary() {
    echo
    if [ "$FAILS" -eq 0 ]; then
        printf '\033[32m통과\033[0m %d/%d\n' "$CHECKS" "$CHECKS"
    else
        printf '\033[31m실패\033[0m %d/%d 틀림\n' "$FAILS" "$CHECKS"
    fi
    [ "$FAILS" -eq 0 ]
}
