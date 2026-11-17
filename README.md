# async-job-lab

Rust · Tokio · Axum · SQLx · MySQL로 만든 **비동기 작업(Job) 서비스**이자, Docker Compose 위에서 진행한 12주 학습 프로젝트입니다.

사용자가 "이 로그 파일에서 이 문자열이 든 줄을 세어 줘"라고 요청하면, 서비스는 요청을 **DB에 먼저 기록한 뒤 202로 접수**하고, 뒤에서 파일을 청크 단위로 읽어 집계합니다. 사용자는 진행 상황을 조회하거나 취소할 수 있습니다.

분석 내용 자체(줄 세기)는 일부러 단순하게 두었습니다. 목적은 그 주변, 즉 **요청 · Future · Tokio task · OS thread · DB 상태의 수명이 어떻게 이어지는지**를 실제로 동작하는 서비스에서 관찰하는 것입니다: 한도와 거절, 취소, timeout, DB 장애, 강제 종료 뒤 복구, 정상 종료, 실행 이미지.

- 전체 일정과 인프라: [`PLAN.md`](PLAN.md) · 코드 단계별 입력·기능·출력: [`backend/PLAN.md`](backend/PLAN.md)
- 주간 기록(실험 증거와 Q&A): [`notes/week-01.md`](notes/week-01.md) ~ [`notes/week-12.md`](notes/week-12.md)
- 원 설계 문서: [`docs/Rust_Tokio_Axum_Project_Plan.docx`](docs/Rust_Tokio_Axum_Project_Plan.docx) (계획 버전 2.1)

## 사용자 입장에서 본 흐름

```bash
# 1. 분석 요청 → 202 (DB에 commit된 뒤에만)
curl -s -X POST localhost:3000/jobs -H 'content-type: application/json' \
     -d '{"file":"sample.log","contains":"ERROR"}'
# {"job_id":"job-1","status":"queued"}

# 2. 진행 조회 (progress는 1초마다 저장되는 중간값)
curl -s localhost:3000/jobs/job-1 | jq '{status, progress}'
# {"status":"running","progress":{"bytes_read":300,"lines_scanned":4,"matching_lines":1}}

# 3. 끝나면 확정 결과(result)가 붙는다
curl -s localhost:3000/jobs/job-1 | jq '{status, result}'
# {"status":"succeeded","result":{"bytes_read":824,"lines_scanned":12,"matching_lines":3}}

# 4. 실행 중 취소 → 202 "요청을 받았다" (아직 멈춘 것은 아니다) → 잠시 뒤 cancelled
curl -s -X POST localhost:3000/jobs/job-2/cancel
# {"job_id":"job-2","status":"cancelling","cancel_requested":true}
```

서비스가 바쁘거나 내려가는 중이면 **명시적으로 거절**합니다.

| 상황 | 응답 |
|---|---|
| 실행 N개 + 대기 Q개가 가득 참 | `503 {"error":"queue_full"}` |
| 접수 창구(채널)가 가득 참 | `503 {"error":"admission_busy"}` |
| DB에 연결할 수 없음 | `503 {"error":"database_unavailable"}` |
| 종료 중 (SIGTERM을 받음) | `503 {"error":"shutting_down"}` |
| COMMIT 응답을 받지 못함 (저장됐는지 모름) | `500 {"error":"commit_unknown","job_id":"job-N"}` |

## 빠른 시작

호스트에는 Docker만 있으면 됩니다. 저장소 루트에서 실행합니다.

```bash
cp .env.example .env
```

**개발용** — 소스를 마운트하고 `cargo watch`로 저장할 때마다 다시 빌드합니다 (debug, 첫 실행은 몇 분).

```bash
docker compose up
```

**실행 이미지** — multi-stage release 빌드, non-root(uid 10001), 앱이 PID 1이라 `docker compose stop`이 정상 종료로 이어집니다.

```bash
docker compose -f compose.yaml -f compose.image.yaml up -d --build
```

- 시작 순서: `mysql`(healthy) → `migrate`(migration 적용 후 exit 0) → `backend`. migration은 매번 실행해도 이미 적용된 것은 건너뜁니다.
- MySQL 데이터는 `./mysql-data/`에 남습니다. 초기화하려면 스택을 내린 뒤 이 디렉터리를 지웁니다.
- `up`할 때 `-f`를 빼면 개발용으로 돌아갑니다. `stop`·`logs`·`exec`는 `-f` 없이도 같은 컨테이너를 가리킵니다.

```bash
curl -i localhost:3000/health   # 200: 프로세스 생존 (DB 무관)
curl -i localhost:3000/ready    # 200: DB 확인 성공 / 503: DB 없음, 200ms 안에 연결 못 얻음, 종료 중
```

단위 테스트 (DB 불필요, 40개):

```bash
cd backend && cargo test
```

## API

| API | 목적 | 응답 |
|---|---|---|
| `GET /health` | 프로세스 생존 | 200 |
| `GET /ready` | 새 요청을 받을 수 있나 (DB, 종료 중 여부) | 200 / 503 |
| `POST /jobs` `{"file", "contains"}` | 분석 요청 | 202 / 400 / 500 `commit_unknown` / 503 |
| `GET /jobs/{id}` | 상태, 진행량, 결과 | 200 / 400 / 404 / 503 |
| `POST /jobs/{id}/cancel` | 취소 요청 | 202 / 404 / 409 `job_already_finished` |

오류 본문은 항상 `{"error": "<기계용 코드>"}`입니다. 로그 원문이나 내부 경로는 응답·DB·로그에 넣지 않습니다.
`/debug/*`는 2주차 thread 관찰용 실험 endpoint입니다 (다음 phase에서 정리 예정).

## Job 상태

```
            claim               분석 끝
 queued ──────────► running ─────────────► succeeded (+ job_results 확정 결과)
   │                  │  │
   │ 취소 요청         │  ├─ 파일 오류 / panic ──► failed (input_missing, task_panicked, …)
   ▼                  │  ├─ 실행 예산 초과 ─────► timed_out
cancelled             │  ├─ SIGTERM + 유예 초과 ► failed (shutdown)
                      │  └─ 강제 종료 → 다음 시작의 복구 ► failed (process_interrupted)
                      │ 취소 요청
                      ▼
                  cancelling ──(Job이 실제로 멈춤)──► cancelled
```

최종 상태는 `version` 조건부 UPDATE로 **한 번만** 확정됩니다 (경합은 DB가 판정).

## 내부 구조: task와 thread

```
curl POST /jobs
  │
  ▼
server task ──(연결 수락, spawn)──► 연결 task: create_job handler
                                         │ mpsc "접수해 줘" + oneshot(답장)
                                         ▼
                                    Manager task: COUNT → INSERT + COMMIT ──oneshot──► handler: 202
                                         │ 시작: recover() (9주차) · 종료: SIGTERM → 유예 → grace_over (10주차)
                                         │ claim → JoinSet.spawn
                                         ▼
                                    Job task(N개까지): 청크 읽기 · 집계 · 1초마다 checkpoint ──► DB
                                         │ tokio::fs의 open/read
                                         ▼
                                    blocking pool thread
```

| thread | 수 | 하는 일 |
|---|---|---|
| main thread | 1 | `main()` Future만: 신호 대기 → 종료 순서 (`SIGTERM received` … `bye`) |
| worker thread | 2 (`worker_threads = 2`) | 나머지 모든 task를 번갈아 poll. task는 `.await`에서 thread를 내놓고, 깨어나면 비어 있는 worker에서 이어서 실행된다 |
| blocking pool | 필요할 때 | 파일 open/read (`tokio::fs` = `spawn_blocking`) |

task 사이는 호출이 아니라 **메시지(mpsc · oneshot · watch · CancellationToken)와 DB**로 이어집니다. 각 task는 자기 상태를 소유하고(`Manager::run(mut self)`), 다른 task는 그 상태에 손댈 수 없습니다 — 소유권이 곧 설계의 경계입니다.

## 핵심 규칙과 그 증거

| 규칙 | 의미 | 확인한 곳 |
|---|---|---|
| **202는 DB commit 뒤에만** | 메모리에 넣은 것만으로 성공이라 하지 않는다. 거절된 요청은 흔적이 없다 | 3주차, 포화 시나리오 (11번째 503, 행 10개) |
| **MySQL이 영속 상태의 기준** | `status='queued'` 행이 곧 대기열. 메모리는 실행용 캐시 | 9주차 복구, shutdown 시나리오 2부 |
| **N · Q · C · P · W는 각각 별도 한도** | 하나를 늘린다고 다른 것이 늘지 않는다 | 5주차, 자원 실험 1~3 |
| **취소 요청 ≠ 실제 종료** | 202 `cancelling` 뒤, Job이 멈춘 것을 확인하고 `cancelled` | 7주차, 취소 시나리오 |
| **최종 상태는 한 번만** | `version` 조건부 UPDATE | 모든 시나리오의 `version=2` |
| **transaction은 짧게** | 연결을 오래 쥐면 다른 요청과 readiness까지 막힌다 | 자원 실험 3 (P=1, GET 1683ms, ready 503) |
| **불확실하면 불확실하다고 답한다** | COMMIT 응답을 못 받으면 `commit_unknown` + job_id | 8주차 |
| **시각은 KST로 저장** | `clock::now_kst()`만 사용, DB·세션·서버 모두 `+09:00` | 3주차 |
| **단일 backend 인스턴스** | 다중 replica의 claim/lease는 범위 밖 | — |

## 통합 시나리오와 자원 실험 (12주차)

`backend/scripts/`의 스크립트는 **HTTP 응답 · DB 레코드 · 로그** 세 증거에 미리 적은 기대값이 모두 나왔는지 판정합니다 ("에러가 없나"가 아니라 "나와야 할 것이 나왔나"). 저장소 루트에서 실행하고, 실행 이미지로 띄워 둔 상태를 전제로 합니다. `.env`의 `JOB_CHUNK_BYTES=50`, `JOB_CHUNK_DELAY_MS=500`으로 Job 하나가 약 8.5초 걸리게 해 둡니다.

```bash
backend/scripts/run-all.sh   # 시나리오 5개, 약 2분
```

| 스크립트 | 원인 | 결과 (확인 항목 수) |
|---|---|---|
| `scenario-cancel.sh` | 실행 중 취소 | 202 `cancelling` → `cancelled`, 진행량 일부, 결과 없음 (15) |
| `scenario-saturation.sh` | N 2 + Q 8이 찬 뒤 하나 더 | 11번째 503 `queue_full`, 행은 10개뿐, running ≤ 2 (12) |
| `scenario-failure.sh` | 정상 A + 없는 파일 B + panic C | B `input_missing`, C `task_panicked`(Manager가 대신 기록), A는 끝까지 `succeeded` (18) |
| `scenario-db-outage.sh` ⚠ mysql stop/start | 실행 중 DB 정지 | `/health` 200 · `/ready`·POST 503, checkpoint만 실패하고 A는 `succeeded` (16) |
| `scenario-shutdown.sh` ⚠ backend stop/kill/start | SIGTERM, 재시작, SIGKILL | 유예 중 503 → `failed(shutdown)` exit 0 / queued는 재시작 뒤 실행 / SIGKILL은 exit 137 → `process_interrupted` (21) |

| 자원 실험 | 바꾼 것 | 관찰 |
|---|---|---|
| `experiment-concurrency.sh` | N 2 → 4 (기다리는 Job 8개) | 35s → 18s. thread는 2개 그대로 — N과 W는 별개 |
| `experiment-cpu.sh` | N 1 → 2 → 4, CPU 1개 (계산하는 Job 4개 × 200MB) | 0.81 → 0.43 → 0.33s, Job 하나 0.20 → 0.28s, CPU 1개면 0.60s — 계산은 thread·CPU가 한계 |
| `experiment-pool.sh` | P 4 → 1 (긴 transaction 하나) | `GET /jobs/A` 5 → 1683ms, `/ready` 200ms 만에 503, checkpoint timeout |

## 설정

모든 값은 `.env`에서 바꿀 수 있습니다 (`.env.example` 참고). compose가 `${VAR:-기본값}`으로 backend에 전달합니다.

| 환경 변수 | 뜻 | 기본값 |
|---|---|---|
| `MYSQL_*` | DB 계정 (`mysql-data/`가 비어 있는 첫 시작 때만 적용) | `.env.example` |
| `MAX_RUNNING_JOBS` | 동시에 실행하는 Job 수 N | 2 |
| `MAX_QUEUED_JOBS` | 대기 Job 수 Q (넘으면 503 `queue_full`) | 8 |
| `ADMIT_CHANNEL_CAPACITY` | Manager에게 접수를 기다리는 요청 수 C (넘으면 503 `admission_busy`) | 16 |
| `DB_MAX_CONNECTIONS` / `DB_ACQUIRE_TIMEOUT_MS` | DB pool 크기 P / 연결을 기다리는 최대 시간 | 4 / 3000 |
| `JOB_CHUNK_BYTES` | 파일을 읽는 단위 | 65536 |
| `JOB_CHECKPOINT_INTERVAL_MS` / `JOB_CHECKPOINT_TIMEOUT_MS` | 진행량 저장 간격 / 한 번의 최대 대기 | 1000 / 500 |
| `JOB_TIMEOUT_MS` | Job 실행 예산 (넘으면 `timed_out`) | 60000 |
| `JOB_FINISH_RETRY_MS` | 최종 저장 재시도 전체 예산 | 10000 |
| `DB_OP_TIMEOUT_MS` | Manager의 claim·list·접수 commit 한 번의 최대 대기 | 1000 |
| `SHUTDOWN_GRACE_MS` | SIGTERM 뒤 실행 중인 Job을 기다리는 시간 | 5000 |
| `RUST_LOG` | 로그 필터 (`info,async_job_lab::probe=debug`면 poll 관찰) | `info` |
| `JOB_CHUNK_DELAY_MS`, `JOB_DEBUG_PANIC_PATTERN`, `JOB_DEBUG_COMMIT_DELAY_MS` | 실험용 (청크마다 쉼, 일부러 panic, COMMIT 전 쉼) | 0 / 없음 / 0 |

compose의 `stop_grace_period: 20s`는 앱이 기다리는 최대 시간(유예 5s + 최종 저장 재시도 10s + 1s = 16s)보다 길게 둡니다. 짧으면 정상 종료 도중에 SIGKILL됩니다 (`scenario-shutdown.sh` 3부, 11주차 `stop -t 3`).

## 디렉터리

```
async-job-lab/
├── backend/
│   ├── src/            # main(신호·종료 순서), api(handler), manager(Manager·Job task), repository(SQL),
│   │                   # analyzer(청크 분석), model, error, clock(KST), probe(poll 관찰), bin/migrate.rs
│   ├── migrations/     # SQL (migrate 바이너리에 컴파일 때 포함)
│   ├── fixtures/       # 입력 로그 샘플 (backend에 read-only로 마운트)
│   ├── scripts/        # 12주차 통합 시나리오·자원 실험
│   ├── Dockerfile      # 실행 이미지 (multi-stage)
│   └── PLAN.md
├── notes/              # 주간 기록 week-01.md ~ week-12.md
├── compose.yaml        # 개발용: mysql + migrate + backend(cargo watch)
├── compose.image.yaml  # 실행 이미지로 바꾸는 덮어쓰기 파일
└── PLAN.md
```

## 12주 동안 붙인 것

| 주 | 주제 | 한 줄 |
|---|---|---|
| 1 | 인프라 | Compose, MySQL, `/health`·`/ready`, `Probe`(poll 관찰) |
| 2 | 파일 분석 | 청크 단위 UTF-8 줄 세기, blocking pool과 worker thread |
| 3 | 접수·조회 | commit 뒤 202, `GET /jobs/{id}`, KST |
| 4 | 실행 엔진 | Manager 하나 + Job task 여럿, panic 수집 |
| 5 | 한도 | N·Q·C·P, 넘치면 503 |
| 6 | 진행량·대기 취소 | checkpoint, `POST /jobs/{id}/cancel` |
| 7 | 실행 중 취소·timeout | `CancellationToken`, 협력적 취소 |
| 8 | DB 장애 | timeout, 최종 저장 재시도, `commit_unknown` |
| 9 | 재시작 복구 | 이전 running → `process_interrupted`, queued는 다시 실행 |
| 10 | 정상 종료 | SIGTERM → 문 닫기 → 유예 → `failed(shutdown)` |
| 11 | 실행 이미지 | release, non-root, 앱이 PID 1 |
| 12 | 통합 검증 | 시나리오 5개 · 자원 실험 3개 · README |

## 한계와 다음

- **단일 인스턴스 전제.** 인스턴스가 둘이면 시작할 때의 복구가 남의 running까지 정리한다 → lease/heartbeat 필요.
- **중복 접수.** `commit_unknown` 뒤 재시도하면 같은 Job이 둘 생길 수 있다 → idempotency key.
- **화면 없음.** curl과 로그로만 관찰했다.
- 정리할 것: `/debug/*` endpoint, 의도한 503도 `ERROR`로 남는 TraceLayer 분류, tracing을 거치지 않는 panic 메시지, 코드의 `TODO(N주차)` 표식 — [`backend/PLAN.md`](backend/PLAN.md) 코드 메모.

## 기술 스택

Rust (edition 2024) · Tokio 1.48 · Axum 0.8.6 · SQLx 0.8.6 (MySQL) · tower-http · tracing · MySQL 8.4 · Docker Compose · debian:bookworm-slim (arm64)

## 참고

- [Axum](https://docs.rs/axum/latest/axum/) · [Tokio graceful shutdown](https://tokio.rs/tokio/topics/shutdown) · [Tokio runtime](https://docs.rs/tokio/latest/tokio/runtime/) · [tokio-util CancellationToken](https://docs.rs/tokio-util/latest/tokio_util/sync/struct.CancellationToken.html) · [SQLx MySQL](https://docs.rs/sqlx/latest/sqlx/mysql/)
