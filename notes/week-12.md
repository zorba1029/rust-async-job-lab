# 12주차 기록 — 통합 검증과 문서

- 기간: 2026-11-15 ~ 11-17
- 커밋: 11주차 이후 12주차 (이 기록과 함께 커밋)
- 계획: [`PLAN.md`](../PLAN.md) "통합 검증 (12주차)", §6 첫 완성본 인수 기준

## 큰 그림

11주 동안의 증거는 흩어져 있었다 — 주마다 job 번호 몇 개, 개발 compose, 손으로 친 curl.
12주차는 그것을 **실행 이미지 위에서, 한 번에, 다시 실행할 수 있는 형태로** 모았다.

```
backend/scripts/
  lib.sh                    공통: req·post_job·wait_status·db·log_count·expect·summary
  scenario-*.sh  (5개)       원인 → HTTP · DB · 로그 세 증거를 기대값과 비교
  run-all.sh                5개를 차례로, ✔/✘ 요약
  experiment-*.sh (3개)      N · CPU · P를 바꿔 가며 관찰
```

## 먼저 그려 본 것과 짚은 곳

| 빈칸 | 내 답 | 짚은 것 |
|---|---|---|
| 1. POST 하나가 거치는 task | server → manager → JoinSet task → DB | 큰 줄기는 맞다. server task는 연결만 받고, handler는 axum이 연결마다 spawn하는 **연결 task**에서 돈다. task 사이는 호출이 아니라 **메시지**(mpsc+oneshot, spawn, DB). 파일 읽기는 blocking pool |
| 2. thread 수, task 수와 같나 | worker 2 + main 1 | 숫자는 맞다(`worker_threads = 2`). **task 수 ≠ thread 수** — 기다리는 task는 thread를 내놓는다. 같은 Manager가 8ms 사이에 ThreadId(02)→(03)으로 옮겨 감 |
| 3. 시나리오 성공 판정 | HTTP 200 / DB commit / 로그 NO ERROR | "에러 없음"이 아니라 **"나와야 할 것이 나왔나"**. DB 장애·panic에서는 warn/error가 나와야 정상. 취소의 cancel 응답은 200이 아니라 202 |

## 판정 원칙

| 증거 | 알려 주는 것 | 한계 |
|---|---|---|
| HTTP 응답 | 서버가 요청을 어떻게 받았나 | 202는 접수일 뿐 결과가 아니다 |
| DB 레코드 | 무엇이 확정됐나 (기준) | 왜, 어떤 순서로는 안 보인다 |
| 로그 | 왜, 어떤 순서로 | 확정 여부는 모른다 |

**타이밍이 정하는 값은 판정하지 않는다** (응답 시간, 재시도 횟수) — 참고로만 출력. 설계가 정하는 값(상태, error_code, version, 행 수, 종료 코드)만 판정한다. 그래서 두 번 실행해도 같은 결과가 나왔다.

## 통합 시나리오 (두 번 실행, 모두 통과)

| 시나리오 | 핵심 증거 | 1차 | `run-all` |
|---|---|---|---|
| 취소 (job-991 / 1010) | 202 `cancelling` → `cancelled` v2 150B, 결과 없음. `cancel job`(Thread 03) → 8ms 뒤 `final state saved`(Thread 02) | 15/15 | 15/15 |
| 포화 (992~1001 / 1011~1020) | 11번째 503 `queue_full`, 행 10개(거절은 흔적 없음), running ≤ 2 | 12/12 | 12/12 |
| 파일 오류·panic (1002~1004 / 1021~1023) | B `input_missing`, C `task_panicked`(Manager가 대신 기록), A는 C의 panic 뒤에도 `succeeded` 824B | 18/18 | 18/18 |
| DB 장애 (1005 / 1024) | `/health` 200, `/ready`·POST 503, checkpoint 6번 실패해도 분석 계속, 재시도 없이 `succeeded` | 16/16 | 16/16 |
| 종료·복구 (1006~1009 / 1025~1028) | 유예 중 503 → `failed(shutdown)` 650B exit 0 / queued는 재시작 뒤 `succeeded` / SIGKILL exit 137 → `process_interrupted` 200B | 21/21 | 21/21 |

### 로그에서 본 것

- **DB 장애의 세 단계**(8주차와 같음): `got 0 bytes at EOF`(mysql이 연결을 끊음) → `timed out`(종료 중, 응답 없음) → `failed to lookup address`(컨테이너 사라짐, 즉시 실패) → `/ready` 503 200ms(다시 시작 중).
- **장애 중 POST 응답 시간**: 1차 5ms, 2차 779ms. 2차는 mysql이 "종료하는 중"일 때 도착해 기다렸다가 DNS 실패. → 응답 시간을 판정하지 않는 이유.
- **panic이 `job started` 로그보다 먼저 찍혔다.** Manager는 spawn한 뒤 로그를 쓰는데, 그 사이 다른 worker가 새 task를 실행해 panic. spawn 순간부터 task는 Manager와 동시에 돈다.
- **panic 메시지에는 시각이 없다.** Rust 기본 panic hook이 stderr에 직접 씀 (tracing을 거치지 않음).
- **의도한 503도 `ERROR … response failed`.** TraceLayer가 모든 5xx를 실패로 분류.
- **`claim timed out, result unknown`** 경고는 대기 Job이 없어도 찍힌다 (기존 메모의 오탐).

## 자원 실험

### 1. N과 thread — 기다리는 Job (`JOB_CHUNK_DELAY_MS=500`, 8개)

| N | 계산 | 측정 | Job 로그의 thread |
|---|---|---|---|
| 2 | 4라운드 × 8.5s = 34s | **35s** | 02, 03 |
| 4 | 2라운드 × 8.5s = 17s | **18s** | 02, 03 |

worker 2개 위에서 Job 4개가 동시에 돌았다. 시간 대부분을 sleep·파일 읽기로 **기다리므로** Pending을 돌려주고 thread를 내놓는다 → N과 W는 별개.

### 2. CPU — 계산하는 Job (`JOB_CHUNK_DELAY_MS=0`, 64KB, 200MB × 4개)

| 설정 | 전체 | Job 하나 평균 |
|---|---|---|
| N=1 | 0.81s | 0.20s |
| N=2 | 0.43s | 0.20s |
| N=4 | 0.33s | **0.28s** |
| N=4, CPU 1개 | 0.66s | **0.60s** |

200MB를 약 0.2초(초당 약 1GB, release). N을 thread 수보다 올리면 전체는 조금 줄지만 **Job 하나가 느려진다**. CPU를 1개로 줄이면 4개가 한 CPU를 나눠 쓴다. N=4가 2배보다 조금 더 빨랐던 것은 파일 읽기가 blocking pool에서 계산과 겹쳤기 때문.

### 3. DB pool P — 긴 transaction (`JOB_DEBUG_COMMIT_DELAY_MS=2000`)

| | P=4 | P=1 |
|---|---|---|
| `GET /jobs/A` | 5ms | **1683ms** (B의 COMMIT까지 기다림) |
| `GET /ready` | 3ms | **207ms = 200ms 제한에서 포기 → 503** |
| A의 checkpoint timeout | 0 | 1 |

DB도 앱도 멀쩡한데 긴 transaction 하나가 연결을 독차지하자 readiness가 실패했다 — 로드밸런서라면 이 인스턴스를 뺀다. 5주차의 "P=1 비교는 하지 않았다"를 채움.

| 자원 | 한계가 보이는 조건 |
|---|---|
| N | 일이 **기다리는** 성격일 때 — N만큼 빨라짐 |
| thread·CPU | 일이 **계산하는** 성격일 때 — N을 올려도 하나하나가 느려질 뿐 |
| P | 누군가 연결을 **오래 쥘** 때 — 다른 요청과 readiness까지 막힘 |

## 구현하며 막힌 곳

- **`"$n으로"` → `n�: unbound variable`.** macOS 기본 bash 3.2가 변수 이름 바로 뒤의 한글 바이트까지 이름으로 읽었다. `${n}으로`처럼 중괄호로 감싸 해결. `set -u` 덕분에 바로 드러났다.

## 질문과 답

**1. 왜 스크립트는 "에러가 없나"가 아니라 기대값을 보나?**
장애 시나리오에서는 warn/error가 나와야 정상이고, 에러 없이 잘못된 상태(취소했는데 succeeded)로 끝나는 실패도 있다. 미리 적은 "나와야 할 것"이 세 증거에 모두 나왔나를 본다.

**2. 왜 세 증거를 다 보나?**
HTTP는 접수 여부, DB는 확정 결과, 로그는 이유와 순서. 하나만으로는 원인과 결과를 함께 설명할 수 없다 (12주차 완료 기준).

**3. 왜 worker 2개로 Job 4개가 동시에 도나? 그런데 CPU 실험에서는 왜 안 빨라지나?**
기다리는 task는 `.await`에서 Pending을 돌려주고 thread를 내놓는다. 계산만 하는 task는 내놓을 일이 거의 없어 thread·CPU가 한계가 된다.

**4. `version=2`는 무엇의 증거인가?**
claim +1, 최종 확정 +1. `running → cancelling`은 version을 올리지 않는다. 늦게 온 두 번째 확정이 있었다면 3이 된다 → "최종 상태는 한 번만".

**5. P=1에서 `/ready`가 207ms에 끝난 것은 빨라서인가?**
아니다. `ready`는 DB 확인에 200ms 제한을 둔다(api.rs). 연결을 못 얻어 포기하고 503을 돌려준 시간이다.

## 회고 (12주를 마치며)

- **좋았던 것:** 요청 · task · thread · DB 상태가 어떻게 이어지는지, 장애·종료·복구에서 무엇이 남는지를 증거로 확인했다. 시나리오 스크립트로 언제든 다시 볼 수 있다.
- **아쉬운 것:** 처음부터 낮은 수준의 세부(경합, 장애, 복구)에 치우쳐 **사용자 입장의 흐름이 없었다.** 그래서 실용성이 잘 느껴지지 않았고 이해도 더 어려웠다. "로그 파일 처리"라는 주제에서 로그 처리 자체의 문제를 기대했지만, 분석은 줄 세기로 단순하게 두어 기대와 달랐다.
- **AI와 함께 배우기:** 설명을 들으면 이해되지만 처음부터 혼자 만들기는 어려운 지점에 있다. 빠른 안내와 준비된 스크립트가 "알아보기"는 키우지만 "만들어 내기"는 키우지 못한다. → 시나리오 스크립트를 천천히 하나씩 다시 실행해 보며 따로 복습한다.
- **다음에는:** 실제로 쓸모 있는 서비스를 **사용자 흐름부터**(웹 화면 → backend → DB) 만들고, 세부(한도, 장애, 복구, 필요하면 Redis·Kafka)는 그 서비스가 필요로 할 때 붙인다. 후보: 수천 명 이상이 같은 순간에 예약을 다투는 시스템.
