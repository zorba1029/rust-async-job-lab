# backend 개발 계획

Rust 코드(`backend/`) 단계별 계획입니다. 각 단계에서 만들 코드의 **입력 · 기능 · 출력**, 체크리스트, 완료 기준을 적었습니다.
전체 일정, 핵심 규칙, 인프라·배포, 작업 방식은 루트의 [`PLAN.md`](../PLAN.md)에 있습니다.

- 표시: ✅ 완료 · 🔶 진행 중 · ⬜ 예정 · ⏸ 보류
- 진행 상황 기준일: 2026-11-08
- 경로는 `backend/` 기준입니다 (`src/analyzer.rs` = `backend/src/analyzer.rs`).

---

## 모듈 구성 (계획서 §14)

| 파일 | 책임 | 상태 |
|---|---|---|
| `src/main.rs` | 설정, pool 생성, 서버 시작 (이후 종료 연결) | ✅ |
| `src/api.rs` | Router, handler, extractor | ✅ |
| `src/probe.rs` | `Probe<F>`: poll 관찰용 Future wrapper | ✅ |
| `src/clock.rs` | 서비스 시각 기준(KST): `now_kst`, `with_kst_offset` | ✅ 3주차 |
| `src/analyzer.rs` | 파일 읽기와 통계 계산, 청크마다 진행량 알림(watch) | ✅ 6주차 |
| `src/bin/migrate.rs` | migration 적용 전용 실행 파일 | ✅ |
| `migrations/` | SQL migration (적용된 파일은 수정하지 않음) | ✅ 0001, 0002 |
| `src/model.rs` | 요청, 응답, Job 상태 타입 | ✅ 3주차 |
| `src/repository.rs` | SQL 접근, 접수 COMMIT 결과 불명확 분류, 시작 복구 | ✅ 9주차 |
| `src/error.rs` | 서비스 오류 → HTTP 응답 (`commit_unknown` 500 + job_id) | ✅ 8주차 |
| `src/manager.rs` | 접수, 대기열, task 추적, checkpoint, 취소 토큰·timeout, DB timeout·최종 저장 재시도, 복구 후 claim | ✅ 9주차 |
| `tests/` | API와 작업 수명 통합 검증 | ⬜ |

## Job 상태 전이

```
queued ──► running ──► succeeded
  │           │    └──► failed
  │           ├──► cancelling ──► cancelled   (종료 확인 후)
  │           └──► timed_out                  (종료 확인 후)
  └──► cancelled                              (대기 중 취소는 바로 확정)
```

- `cancelling`에서도 완료나 실패가 먼저 확정될 수 있습니다. 먼저 확정된 결과는 이후의 취소 요청으로 덮어쓰지 않습니다.
- 모든 전이는 `status`와 `version`을 조건으로 건 UPDATE로 합니다. `rows_affected == 0`이면 다른 경로가 먼저 바꾼 것입니다.

---

## 1주차 — 서버 골격과 DB 연결 ✅

**목표:** `/health`와 `/ready`를 분리하고, DB가 없어도 서버가 시작하게 합니다.

| 구성 요소 | 입력 | 기능 | 출력 |
|---|---|---|---|
| `GET /health` | HTTP 요청 | DB와 무관한 생존 확인 | 200 |
| `GET /ready` | HTTP 요청 | pool에서 연결을 얻어 `SELECT 1`, 전체 200ms 제한 (`select!`) | 200 / 503 |
| `GET /debug/slow` | HTTP 요청 | 연결을 10초 점유 (풀 포화 실험용) | 200 / 503 |
| `Probe<F>` | 감쌀 Future | poll마다 횟수·시간·thread ID 출력 | 내부 Future의 결과를 그대로 반환 |
| pool (`main.rs`) | `DATABASE_URL` | `connect_lazy` + `acquire_timeout(3s)` + `max_connections(1)` | DB 없이도 시작하는 서버 |
| `migrate` | `DATABASE_URL`, `migrations/*.sql` (컴파일 시 포함) | 적용되지 않은 migration만 순서대로 적용 | exit 0 / 0이 아닌 값 |
| `0001_create_jobs.sql` | — | `jobs`: 상태·`version`·시간·제어·진행 컬럼, `(status, created_at)` 인덱스 | 스키마 |

**관찰한 것**
- [x] `connect` → `connect_lazy`: 시작 시점의 DB 의존성 제거. URL만 검사하므로 async가 아니고, 실제 연결은 첫 `acquire()`에서 맺음
- [x] `acquire_timeout` 비교: 포화 시 두 번째 요청이 30초 설정에서는 약 18.9초 대기 후 200, 3초 설정에서는 3.0초 후 503
- [x] Probe로 확인한 Waker 출처: **pool 반환** / **I/O driver(epoll)** / **time driver(timeout)**
- [x] 8.9초를 기다려도 poll은 2번. 기다리는 동안 worker thread를 쓰지 않음
- [x] 첫 연결 handshake 20~30ms, 그중 poll 한 번이 약 11~15ms 동안 CPU 사용 (TLS/인증 계산으로 추정)
- [x] `multi_thread`에서 같은 Future가 thread 2와 3을 오가며 poll됨

---

## 2주차 — 청크 단위 파일 분석 ✅

**목표:** 파일 전체를 메모리에 올리지 않고 UTF-8 로그를 나누어 읽으며 집계합니다. 분석 중에도 다른 HTTP 요청에 응답합니다.

**의미:** 첫 핵심 로직이자, "`multi_thread`도 긴 동기 계산을 자동으로 선점하지 않는다"를 확인하는 단계입니다.

### 2-1. `LineAnalyzer` — I/O 없는 순수 로직 ✅

| | 내용 |
|---|---|
| **입력** | `new(pattern, max_line_bytes)` → `feed(chunk: &[u8])` 여러 번 → `finish()` |
| **기능** | 청크를 `'\n'`마다 잘라 완성된 행을 처리합니다. 끝나지 않은 행은 `pending`에 보관했다가 다음 청크와 합칩니다. 행마다 길이 → UTF-8 → 포함 여부를 검사합니다. |
| **출력** | `feed` → `Ok(())`(결과는 내부에 누적) / `Err(InvalidUtf8 \| LineTooLong)`<br>`stats()` → 중간 진행량<br>`finish()` → `Stats { bytes_read, lines_scanned, matching_lines }` |

규칙
- 마지막 행에 개행이 없어도 1행입니다. 끝의 `'\n'`은 빈 행을 만들지 않습니다.
- 대소문자를 구분하고, 한 행에 여러 번 나와도 1로 셉니다.
- 행 길이 한도는 `'\n'`이 오기 전이라도 넘는 즉시 실패합니다 (메모리 사용을 행 길이 한도로 묶기 위해).
- 테스트 17개. 대부분 청크 크기를 1바이트부터 전체 길이까지 바꿔 가며 같은 결과인지 확인합니다(`run_all_chunk_sizes`).

### 2-2. 정리와 개념 확인 ✅

- [x] `analyzer.rs`의 "생각해 볼 것" 질문 (답은 `analyzer.rs` 주석에 정리)
  - `'\n'`으로 먼저 나누면 UTF-8 검사가 왜 안전한가 (0x0A가 멀티바이트 문자 안에 나올 수 있나)
  - 검색 문자열이 청크 경계에 걸쳐도 왜 제대로 매칭되는가
  - 복사 없이 chunk 슬라이스를 그대로 검사할 수 있는 경우는 언제인가
  - `finish`가 `self`를 받는 이유
- [x] 리뷰 반영: `pending`이 비어 있으면 `concat` 없이 슬라이스를 그대로 검사 (할당이 행마다 → 청크당 최대 1번). `[..]`는 가독성을 위해 유지

### 2-3. 실제 파일 읽기 ✅

| | 내용 |
|---|---|
| **입력** | 입력 디렉터리 기준 상대 경로(`sample.log`), 검색 문자열, 청크 크기, 행 길이 한도 |
| **기능** | 경로가 입력 디렉터리 밖으로 벗어나지 않는지 검사 → `tokio::fs::File`로 청크를 읽어 `feed` → `finish` |
| **출력** | `Stats` / 오류 (파일 없음, 경로 위반, `InvalidUtf8`, `LineTooLong`) |

결정: 입력 디렉터리 `backend/fixtures` → 컨테이너 `/data/input`(read-only, `INPUT_DIR`), 청크 64KB, 행 길이 한도 64KB

- [x] 준비: tokio `fs`·`io-util` feature, compose mount, `backend/fixtures/sample.log`(12행, `ERROR` 3행, 824바이트), `AnalyzeFileError`, 뼈대, 테스트 7개
- [x] `resolve_input_path`: 경로 검증 (일반 이름만 허용 — `..`, 절대 경로, `.`, 빈 문자열 거절). 3주차 `POST /jobs`의 400 응답으로 이어짐
- [x] `analyze_file`: 버퍼 하나를 재사용하며 청크 단위로 읽어 `feed` → `finish` (테스트 24개 통과)
- [x] 개념 정리: 허용 목록 vs 거절 목록, `Path::join`의 절대 경로 규칙, 부분 읽기(`n == 0`만 파일 끝), 메모리 = 청크 + 행 한도 (파일 크기와 무관)
- 입력 파일과 디렉터리 mount는 루트 [`PLAN.md`](../PLAN.md) 참고

### 2-4. 관찰 실험 ✅

| endpoint | 입력 | 기능 | 출력 |
|---|---|---|---|
| `GET /debug/analyze` | `file`, `contains`, 선택 `chunk_bytes`, `delay_ms` | `INPUT_DIR` + `resolve_input_path` → `analyze_file` | 200 `Stats` JSON / `{"error": code}`: 400 `invalid_path`·`empty_pattern`, 404 `input_missing`, 422 `invalid_utf8`·`line_too_long`, 500 `io_error` |
| `GET /debug/block` | `ms` | async handler 안에서 `std::thread::sleep` (나쁜 예) | 처리한 thread ID |
| `GET /debug/block_offload` | `ms` | 같은 대기를 `spawn_blocking`에 맡김 | handler thread와 blocking thread ID |

- [x] 준비: `serde`, `AnalyzeOptions { max_line_bytes, chunk_bytes, chunk_delay }`, `AppState { pool, input_dir }`, router, handler 뼈대, 테스트 1개(`chunk_delay_slows_down_but_keeps_result`)
- [x] `analyze_file`: `chunk_delay`만큼 청크마다 쉬기(`feed` 뒤, 0이면 건너뜀), `File::open`·`read`를 `Probe`로 감싸기
- [x] `debug_analyze`, `error_response`: query → 경로 검증 → 분석 → 오류 코드별 HTTP 상태 (본문은 `err.code()`)
- [x] `debug_block`(나쁜 예, `std::thread::sleep` 유지), `debug_block_offload`
- [x] backend 컨테이너 다시 만들기 (`fixtures` mount, `INPUT_DIR` 적용)
- [x] curl로 정상·오류 경우 확인: 200 (824바이트, 12행, `ERROR` 3행) / 400 `invalid_path`·`empty_pattern` / 404 `input_missing` / `contains` 없음은 axum이 400(text/plain)
- [x] 실험 1~3 (아래 결과)
- [x] `tokio::fs`가 내부적으로 blocking pool을 쓰는 것을 실험 결과로 설명

**관찰 결과** (worker_threads = 2)

| 실험 | 요청 | 기다리는 방식 | 결과 | `/health` |
|---|---|---|---|---|
| 1 | analyze 1개, 50B × 17청크 × 500ms | `tokio::time::sleep().await` | 8.58초 | 10회 모두 2~3.6ms |
| 2 | analyze 4개 동시, 각 9청크 × 200ms | 같음 | **4개 모두 1.86초** | — |
| 3a | block 5초 × 2개 동시 | `std::thread::sleep` (worker 위) | 5초 | **4.5초** (worker 둘 다 막힘) |
| 3b | block 2초 × 3개 동시 | 같음 | **2초, 2초, 4초** (worker 수만큼만 진행) | — |
| 3c | block_offload 5초 × 3개 동시 | `std::thread::sleep` (blocking pool) | 3개 모두 5초. handler는 worker 2·3, sleep은 thread 4·5·6 | 3ms |

- **`file.open`, `file.read`는 824바이트 파일에서도 매번 Pending 1번 → Ready.** 일반 파일은 epoll로 기다릴 수 없어 `tokio::fs`가 blocking pool에 넘기고, 끝나면 blocking thread가 Waker를 깨운다. Pending과 Ready의 worker가 다른 경우가 많다 (3 → 2).
- **Waker 출처 네 번째: blocking pool 작업 완료.** (pool 반환, I/O driver, time driver에 이어)
- **동시성 ≠ 병렬성:** worker 2개가 동시에 실행하는 것은 2개뿐이지만, Pending으로 기다리는 task는 몇 개든 함께 진행된다. W가 N을 제한하지 않으므로 N·Q는 직접 제한해야 한다 (5주차).
- **선점 없음:** Tokio는 실행 중인 poll을 빼앗지 못한다. `.await` 없이 오래 걸리는 일(동기 sleep, CPU 계산, 동기 라이브러리)은 그 worker를 막는다. 해결은 `spawn_blocking`으로 다른 OS thread에 옮기는 것.
- **`sleep(0)`도 비용이 있다:** 타이머 해상도 1ms. 지연 0일 때 건너뛰자 테스트 전체 0.30s → 0.04s.
- `?`로 일찍 반환하면 함수 끝의 로그가 찍히지 않는다 (오류 요청은 BEGIN만 남음).
- `file.open` 첫 poll 2ms: 쉬던 blocking pool이 새 OS thread를 만드는 비용으로 추정 (기본 10초 유휴 후 정리).

**완료 기준:** 파일 전체를 적재하지 않고 분석하며 다른 HTTP 요청에 응답합니다. multi_thread도 긴 동기 계산을 선점하지 않음을 설명할 수 있습니다.

---

## 3주차 — 접수와 조회 API ✅

**목표:** `POST /jobs`가 Queued 레코드를 commit한 뒤에 202를 반환합니다. `GET /jobs/{id}`로 저장된 상태를 조회합니다.

**의미:** 가장 중요한 **저장 경계**를 처음 구현합니다. "응답했다 = 서비스가 책임지기 시작했다"를 DB commit으로 보장합니다. 이번 주에는 실행하지 않으므로 상태는 계속 `queued`입니다.

| API | 입력 | 기능 | 출력 |
|---|---|---|---|
| `POST /jobs` | JSON `{"file": "sample.log", "contains": "ERROR"}` | 검증 → `begin` → `INSERT ... 'queued'` → **`commit` 확인** | **202** `{"job_id":"job-1","status":"queued"}` / 400 / 503 |
| `GET /jobs/{id}` | `job-1` | DB에서 현재 스냅샷 조회 | **200** `{job_id, status, file, contains, progress, created_at, started_at, finished_at, updated_at, cancel_requested, error_code}` / 400 / 404 |

결정: 런타임 `query`/`query_as`, 명시적 `begin`/`commit`, 접수 시에는 경로 **형식만** 검사(파일 존재는 실행 때 `input_missing`)

**시각은 KST로 저장한다** (3주차에 UTC에서 변경. 지금은 시간 변환이 학습 핵심이 아니므로 DB를 직접 볼 때 헷갈리지 않게 한다):
- 현재 시각은 `clock::now_kst()` 하나만 쓴다 (밀리초까지). `Utc::now()`, `Local::now()`를 DB에 넣지 않는다.
- DB와는 `NaiveDateTime`(값은 KST)으로만 주고받는다. sqlx 세션 `time_zone='+09:00'`에서는 `DateTime<Utc>`가 9시간 어긋난다 (sqlx 문서 경고).
- sqlx 세션(`main.rs`)과 MySQL 서버(`compose.yaml`의 `--default-time-zone=+09:00`) 모두 `+09:00`. `NOW()`도 KST.
- API 응답은 KST 값에 `+09:00`을 붙인다: `2026-10-17T11:00:00.123+09:00`
- `0001` migration 주석의 "UTC로 저장"은 이 결정 이전의 것이다. 적용된 migration은 checksum 때문에 고치지 않는다.
- 다른 시간대의 사용자·서버가 생기면 다시 검토한다.

오류 응답은 모두 `{"error": code}` (`error.rs`):

| code | 상태 | 언제 |
|---|---|---|
| `invalid_json` | 400 | 본문이 JSON이 아니거나 필드 누락·타입 틀림 |
| `invalid_path`, `empty_pattern`, `pattern_has_newline`, `field_too_long` | 400 | 요청 검증 실패 |
| `invalid_job_id` | 400 | `job-42` 형식이 아님 |
| `job_not_found` | 404 | 없는 id |
| `database_unavailable` | 503 | 연결·pool 대기 timeout·쿼리·commit 실패 (202를 주지 않음) |
| `internal_error` | 500 | DB의 status가 모르는 값 |

### 3-1. 타입과 검증 (`model.rs`)
- [x] 준비: `JobStatus`, `JobId`, `CreateJobRequest`, `JobAccepted`, `JobView`, `error.rs`(`ApiError` + `IntoResponse`), 테스트 7개
- [x] `JobStatus::as_str`, `parse` — DB `CHECK` 제약과 같은 문자열
- [x] `JobId::to_external`, `parse_external` — 같은 Job을 가리키는 표기는 하나만 (`job-042`, `job-+42` 거절)
- [x] `CreateJobRequest::validate` — 경로 형식, 빈 검색어, `'\n'` 포함, 255**자** 초과
- [x] `clock.rs`(KST 기준), DB 시각 타입 `NaiveDateTime`, 응답 시각 `DateTime<FixedOffset>`, 테스트 3개

### 3-2. SQL (`repository.rs`)
- [x] 준비: `JobRow`(`FromRow`), `NewJob`, 함수 시그니처, chrono feature
- [x] `insert_queued`: `begin` → `INSERT` → `last_insert_id` → `commit`
- [x] `get_job`: `query_as` + `fetch_optional`

### 3-3. handler (`api.rs`)
- [x] 준비: `/jobs`, `/jobs/{id}` router, `job_view`(행 → 응답), `JsonRejection`을 `invalid_json`으로 받는 자리
- [x] `create_job`, `read_job`

### 3-4. 실험 (직접 Docker)

| # | 실험 | 결과 |
|---|---|---|
| 1 | 접수 → `restart backend` → 조회 | ✅ 같은 내용 (밀리초까지). 상태의 기준은 메모리가 아니라 DB |
| 2 | MySQL 정지 중 접수 | ✅ 503 `database_unavailable`, 행 생기지 않음 (로그 원인과 응답 시간은 기록 안 함) |
| 3 | `/debug/slow`로 pool(크기 1) 점유 중 접수 | ✅ 503, 3.008초 (`PoolTimedOut`), 행 생기지 않음 |
| 4 | `begin`·`INSERT`·`commit`을 `Probe`로 | ✅ 정상: begin 3ms / insert 16ms / commit 6ms, 총 36ms. 포화: `tx.begin`만 3,005ms 후 Ready(값은 Err), insert·commit은 실행 안 됨 |
| 5 | 저장된 시각 | ✅ HTTP `date` 13:51:11 GMT = DB `created_at` 22:51:11.208 = API `22:51:11.208+09:00`. `NOW()`도 KST |

- 실패한 접수는 `AUTO_INCREMENT` 번호를 쓰지 않았다 (INSERT를 보내기 전에 실패). 다음 접수가 `job-3`. rollback된 INSERT는 번호를 쓰므로 id에 빈 번호가 생길 수 있다.
- SQL 오타(괄호 누락, 1064)도 클라이언트에게는 503 `database_unavailable`로 보였다. 503이면 서버 로그의 원인부터 본다.
- 같은 요청을 다시 보내면 새 Job이 생긴다 (재시도와 구분 불가 → idempotency key는 후속).
- `/jobs/{id}`에 POST하면 axum router가 405(`allow: GET,HEAD`, 본문 없음)로 거절한다. handler와 `error.rs`를 거치지 않는다.

**완료 기준:** 저장 경계가 명확하고 DB 오류를 성공으로 보고하지 않습니다. query와 transaction이 기다리는 동안 연결과 요청 데이터의 소유자를 설명할 수 있습니다.

---

## 4주차 — Job Manager와 실행 ✅

**목표:** Manager가 DB의 Queued를 골라 Running으로 바꾸고, Job task에서 분석한 뒤 결과와 Succeeded를 한 transaction으로 저장합니다.

**의미:** HTTP 요청이 끝나도 작업이 계속되는 구조입니다. HTTP 연결 task와 Job task가 다르다는 것을 코드로 구분합니다.

```
POST /jobs ─ commit ─► 202 (요청 끝)
     └─ notify_queued ─► Manager::run 루프 (서버 시작 때 spawn한 task 1개)
                          ├─ start_ready_jobs: 자리(N)가 있으면 claim_next_queued (queued → running)
                          ├─ spawn_job: JoinSet에 run_job 등록
                          └─ on_task_done: 완료·panic 수집 (panic이면 failed task_panicked)
run_job: resolve_input_path → analyze_file → finish_succeeded / finish_failed
```

결정: 채널 통지 + 1초마다 DB 확인, 결과는 `job_results`(0002), 실험용 지연은 환경 변수(`JOB_CHUNK_BYTES`, `JOB_CHUNK_DELAY_MS`), panic 실험은 `JOB_DEBUG_PANIC_PATTERN`, cargo watch는 `src`·`migrations`·`Cargo.toml`·`build.rs`만 감시

| 함수 | 입력 | 기능 | 출력 |
|---|---|---|---|
| `repository::claim_next_queued` | pool, owner_id, now | 오래된 Queued 1개 SELECT → `UPDATE … WHERE id=? AND status='queued' AND version=?` | `Some(ClaimedJob)` / `None`(없음 또는 경합에서 짐) |
| `repository::finish_succeeded` | `ClaimedJob`, `Stats`, now | tx: `running → succeeded` UPDATE(진행 컬럼도) → `job_results` INSERT → commit | `true` / `false`(다른 경로가 먼저 바꿈) |
| `repository::finish_failed` | id, version, error_code, now | `running → failed` UPDATE | `true` / `false` |
| `repository::get_result` | id | `job_results` 조회 | `Option<Stats>` |
| `manager::run_job` | `ClaimedJob`(소유), `JobContext`(소유) | 경로 확정 → 분석 → 최종 저장 → 로그 | `()` |
| `Manager::start_ready_jobs` | — | `running.len() < max_running`인 동안 claim → spawn | — |
| `Manager::on_task_done` | `join_next_with_id` 결과 | 정상이면 `tasks`에서 제거, panic이면 `finish_failed(…, "task_panicked")` | — |
| `Manager::run` | 통지 채널, tick, JoinSet | `start_ready_jobs` 후 `select!`로 세 사건 대기 | 끝나지 않음 |
| `create_job` | — | commit 뒤 `manager.notify_queued(id)` | 202 그대로 |

### 4-1. 준비 (Claude)
- [x] `0002_create_job_results.sql`, `manager.rs`(설정, 명령 채널, `ManagerHandle`, `JobContext`, `spawn_job`), `main.rs`(환경 변수 → `ManagerConfig`, Manager spawn), `AppState.manager`, `JobView.result`, compose 환경 변수와 cargo watch 감시 대상

### 4-2. SQL (`repository.rs`)
- [x] `claim_next_queued`, `finish_succeeded`, `finish_failed`, `get_result`

### 4-3. Job task (`manager.rs::run_job`)
- [x] 경로 확정 → `analyze_file` → 최종 저장, 실험용 panic

### 4-4. Manager 루프 (`manager.rs`)
- [x] `start_ready_jobs`, `on_task_done`, `run`(`select!`)
- [x] `create_job`에서 `notify_queued`

### 4-5. 실험 (직접 Docker)

설정: `JOB_CHUNK_BYTES=50`, `JOB_CHUNK_DELAY_MS=500` (Job 하나 약 8.5초), N=2, W=2

| 실험 | 결과 |
|---|---|
| 쌓여 있던 `job-1`~`job-7` | Manager가 뜨자 **통지 없이** DB만 보고 74ms 안에 순서대로 처리. 모두 `version 2`, `owner_id` = 컨테이너 hostname |
| 통지 효과 | 접수 → 시작: 통지 없음 909ms(tick) / 통지 9ms / 자리 대기 후 앞 Job 종료 7ms 뒤(task 완료) |
| A. 요청 종료 후 | 접수 0.04초, 1초 시점 `running`, **분석 도중 `/ready` 200**(pool 크기 1), 8.57초 뒤 `succeeded` + `result` |
| B. 동시 3개 (N=2) | 1초: 2개 `running` + 1개 `queued`. 앞 둘 종료(08.957) 7ms 뒤 셋째 시작(08.964). 전체 약 17.1초 |
| C. 없는 파일 | 접수 202 → 실행 시 `failed` `input_missing` (5ms) |
| D. panic | `__panic__` Job 3ms 만에 `failed` `task_panicked`, 같이 넣은 Job은 영향 없이 `succeeded` |
| Manager 자체 panic (구현 전 `todo!`) | 서버는 계속 동작, 그러나 `JoinHandle`을 버려 아무도 모르고 Job은 `queued`로 남음 |

- [x] W와 N 분리 확인 — 5주차에 N=20, worker 2개로 Job 20개가 동시에 진행 (약 2.68초에 함께 종료)

자세한 기록과 스스로 답해 볼 질문: [`notes/week-04.md`](../notes/week-04.md)

**완료 기준:** 요청 종료 후에도 작업이 계속되고 완료·panic을 수집합니다. `Send`와 `'static` 제약을 소유권 관점에서 설명하며 transaction을 분석 전체 동안 보유하지 않습니다.

---

## 5주차 — 한도 분리 ✅

| | 내용 |
|---|---|
| **입력** | 설정값 N(기본 2), Q(기본 8), P(pool), 명령 채널 용량 |
| **기능** | 실행 자리(semaphore 등)를 확보한 뒤 시작, 대기 수가 Q를 넘으면 접수 거절 |
| **출력** | 정상 202, 포화 **503** |

**설계 (A안: Manager가 접수, 계획서 81·219·223행)**

```
POST /jobs ─ validate ─ manager.admit(req)
               tx.try_reserve()  ── 자리 없음 → 503 admission_busy   (C)
               permit.send(Admit{req, reply}) ─► Manager: count_queued >= Q → reply(QueueFull) → 503 queue_full
               reply.await ◄──────────────────            else insert + commit → reply(Ok(id))
             202                                          다음 반복 start_ready_jobs가 바로 claim (N)
```

| 한도 | 환경 변수 (기본) | 지키는 곳 |
|---|---|---|
| N 실행 | `MAX_RUNNING_JOBS` (2) | Manager `running.len()` (4주차 그대로) |
| Q 대기 | `MAX_QUEUED_JOBS` (8) | Manager가 접수할 때 DB queued 수. Manager 한 곳에서만 세므로 경합 없음 |
| C 접수 대기 | `ADMIT_CHANNEL_CAPACITY` (16) | handler의 `try_reserve` |
| P pool | `DB_MAX_CONNECTIONS` (4), `DB_ACQUIRE_TIMEOUT_MS` (3000) | sqlx pool. N + Manager + API 조회가 함께 씀 |

준비됨(Claude): tokio `sync` feature, 환경 변수 연결(main.rs, compose.yaml, .env.example), `ApiError::{QueueFull, AdmissionBusy, ManagerUnavailable}`, `AdmitRequest`/`AdmitError`/`ManagerCommand::Admit` 타입.

구현 (TODO 번호 순서):
- [x] 5주차-0 `repository::count_queued` (covering index `idx_jobs_status_created`, EXPLAIN `Using index`)
- [x] 5주차-1 `ManagerHandle::admit` (try_reserve → oneshot → send → reply.await)
- [x] 5주차-2 `Manager::admit` (count → Q 확인 → insert_queued, DB 오류는 `AdmitError::Database`)
- [x] 5주차-3 `Manager::run`의 Admit 분기 (`Result`를 그대로 `reply.send`, 실패하면 `requester gone` 로그)
- [x] 5주차-4 `create_job`이 `manager.admit` 사용 (`State(pool)` 제거)
- [x] 실험: 포화 시 202/503 개수, queued·running 수가 Q·N을 넘지 않음, C 초과
- [ ] P=1과 P=4 비교 — 하지 않음 (P=4에서는 Job 20개 저장이 21ms로 병목이 아니었음)

- [x] 한도를 환경 변수로 (`DB_MAX_CONNECTIONS` 등 — 1주차 보류 항목)
- [x] permit을 누가 들고 있는지와 실제 작업 수명이 일치하는지 검토 (채널 permit: reserve~send, oneshot `reply`: Manager가 답할 때까지, 실행 자리: `JoinSet` spawn~join)
- [ ] pool 부족이 무제한 task 대기로 번지지 않음 — 대기는 N·C·`acquire_timeout`으로 묶여 있지만, P=1이나 N ≫ P 버스트로 확인하지 않음

설정: `JOB_CHUNK_BYTES=64`, `JOB_CHUNK_DELAY_MS=200` (Job 하나 약 2.65초), W=2, P=4

| N | Q | C | 요청 | accepted / busy / queue_full | 관찰 |
|---|---|---|---|---|---|
| 2 | 8 | 16 | 30 동시 | 10 / 13 / 7 | 채널에 들어간 17 = C + Manager가 꺼낸 1. busy 비율은 실행마다 다름 |
| 2 | 8 | 64 | 30 동시 | 10 / 0 / 20 | C > 버스트면 전부 Manager에서 `COUNT(*)` 후 거절 |
| 2 | 46 | 64 | 30 동시 | 30 / 0 / 0 | 거절 대신 대기 (queued 최대 28/46, 2개씩 15차례) |
| 20 | 46 | 64 | 30 동시 | 30 / 0 / 0 | 전체 5.38초 (N=2이면 약 39초). W=2로 20개 동시 실행 |
| 20 | 46 | 64 | 100 (`-P 30`) | 66 / 0 / 34 | 두 번 모두 66 = **N+Q** (결정적 상한) |
| 20 | 46 | 64 | 100 (0.13초 간격) | 100 / 0 / 0 | queued 최대 1: 도착 속도 ≈ 처리 속도 |
| 1000 | 200 | 100 | 500 (0.13초 간격) | 500 / 0 / 0 | running 계속 19 = λ(7.1/s) × W(2.65s) (Little의 법칙) |

자세한 기록과 스스로 답해 볼 질문: [`notes/week-05.md`](../notes/week-05.md)

**완료 기준:** 다수 요청에서 실제 실행 수와 backlog 한도가 유지됩니다.

---

## 6주차 — 진행량 checkpoint와 대기 Job 취소 ✅

| 기능 / API | 입력 | 기능 | 출력 |
|---|---|---|---|
| checkpoint | `LineAnalyzer::stats()` | 일정 간격으로 진행 컬럼과 `updated_at` UPDATE | 조회 응답의 진행량 |
| `POST /jobs/{id}/cancel` | Job ID | `cancel_requested` 저장 → Queued면 `cancelled` 확정 | **202** / 404 / 409 (이미 종료) |

**설계 (2026-11-01 결정)**

```
run_job ─ analyze_with_checkpoints
            watch::channel(Stats) ── analyze_file이 청크마다 stats()를 알림 (DB를 모른다)
            pin!(analysis)
            loop select!
              ├─ &mut analysis 완료 → 결과 반환 → finish_succeeded / finish_failed (4주차 그대로)
              └─ tick (JOB_CHECKPOINT_INTERVAL_MS, 기본 1000) → save_progress(마지막 값)  version은 올리지 않음

POST /jobs/{id}/cancel ─ request_cancel (Manager를 거치지 않고 DB 조건부 UPDATE)
   1. WHERE status='queued'  → cancelled 확정 (version+1)          → 202 cancelled  (claim과 경합: DB가 판정)
   2. WHERE status IN (running, cancelling) → cancel_requested만    → 202 running    (실제 중단은 7주차)
   3. 둘 다 0행 → SELECT status: cancelled → 202 (멱등) / 다른 최종 상태 → 409 / 없음 → 404
```

준비됨(Claude): `analyze_file`의 `progress: Option<&watch::Sender<Stats>>` 인자, `JOB_CHECKPOINT_INTERVAL_MS`(main.rs, compose.yaml, .env.example), `ManagerConfig/JobContext.checkpoint_interval`, `CancelOutcome`, `CancelAccepted`, `ApiError::JobAlreadyFinished`(409 `job_already_finished`), 라우트 `POST /jobs/{id}/cancel`, progress 테스트 2개(6주차-1 전에는 실패).

구현 (TODO 번호 순서):
- [x] 6주차-0 `repository::save_progress` (running·version 조건, version은 그대로)
- [x] 6주차-1 `analyze_file`이 feed 뒤 progress 알림 — `send_replace` (`send`는 receiver가 없으면 값을 버린다)
- [x] 6주차-2 `manager::analyze_with_checkpoints` (pin + `select!` + interval). 가드는 `let stats = *rx.borrow();`로 `.await` 전에 해제
- [x] 6주차-3 `repository::request_cancel` (queued 확정 → running 의도 → 현재 상태 판정). 비최종·모르는 상태는 `CancelOutcome::Unexpected`
- [x] 6주차-4 `api::cancel_job` (`CancelOutcome` → 202/404/409, `Unexpected` → 500 `corrupt_row`)
- [x] 실험: 실행 중 조회에서 progress·`updated_at`이 간격마다 늘어남, queued 취소 후 시작되지 않음, 실행 중 취소는 계속 돌아 succeeded(+`cancel_requested`), 종료된 Job 409, 재취소 202

- [x] 취소와 실행 시작의 경합: 둘 다 조건부 UPDATE → `rows_affected`로 승패 판정 (sqlx-mysql은 `CLIENT_FOUND_ROWS` → matched rows)
- [x] 조회 스냅샷이 조금 늦을 수 있음을 `updated_at`으로 표시

**실험 결과** (청크 64B, 지연 500ms, 간격 1000ms · 상세: [`notes/week-06.md`](../notes/week-06.md))

| 관찰 | 결과 |
|---|---|
| checkpoint | 0 → 128 → … → 768 (1초마다 +128), `updated_at` .367~.372 고정 격자, succeeded에서 824 |
| 대기 취소 | 202 `cancelled`, 이후 claim 로그 없음, progress 0 |
| 실행 중 취소 | 202 `running` → 끝까지 돌아 succeeded + `cancel_requested: true` (7주차 과제) |
| 재취소 / 종료 후 / 없는 id / 잘못된 id | 202 / 409 / 404 / 400 |

**완료 기준:** 취소가 확정된 대기 작업은 시작되지 않습니다.

---

## 7주차 — 실행 중 취소와 timeout ✅

| | 내용 |
|---|---|
| **입력** | 취소 요청 (DB `cancel_requested` + 메모리 `CancellationToken`), 실행 예산 `timeout_ms` |
| **기능** | 분석 루프가 청크 사이에서 토큰 확인 → 중단 → 종료 확인 후 상태 확정 |
| **출력** | `cancelling` → `cancelled`, 또는 `timed_out` |

**설계 (2026-11-02 결정)**

```
POST /jobs/{id}/cancel ─ request_cancel
   queued  → cancelled (6주차 그대로)
   running → cancelling (cancel_requested, version 그대로) ─ notify_cancel(try_send, 힌트) → 202 cancelling
                                                               │
Manager ─ Cancel 명령 ─────────────────────────────────────────┘─► tokens[id].cancel()   (빠른 경로)
        └ tick: list_cancelling(owner_id) ──────────────────────► tokens[id].cancel()   (통지 누락 대비)

run_job ─ analyze_with_checkpoints(…, token) → JobOutcome
            loop select!
              ├─ &mut analysis     → Succeeded / Failed
              ├─ token.cancelled() → Cancelled(마지막 진행량)  ┐ return → analysis drop = 분석 중단
              ├─ &mut deadline     → TimedOut(마지막 진행량)   ┘ (sleep(timeout_ms), pin)
              └─ tick              → save_progress
          finish_succeeded / finish_failed / finish_stopped(cancelled|timed_out)
          모두 WHERE status IN ('running','cancelling') AND version = ?  → 먼저 확정한 쪽이 이긴다
```

준비됨(Claude): `tokio-util 0.7.18`(CancellationToken), `ClaimedJob.timeout_ms`(claim에서 읽음), `JOB_TIMEOUT_MS`(main.rs → `AppState.job_timeout_ms` → `JobTimeout` → create_job, compose, .env.example), `ManagerCommand::Cancel`, `ManagerHandle::notify_cancel`, `Manager.tokens`, `JobOutcome` + `From<Result<…>>`, `run_job`/`analyze_with_checkpoints`의 token 인자, 뼈대 `finish_stopped`, `list_cancelling`, `cancel_running`, `recheck_cancelling`.

구현 (TODO 번호 순서):
- [x] 7주차-0 repository: `request_cancel` 2단계 running → cancelling, `finish_succeeded`/`finish_failed`/`save_progress`가 cancelling도 허용
- [x] 7주차-1 repository: `finish_stopped`, `list_cancelling`
- [x] 7주차-2 manager: 토큰 수명 (`spawn_job` 등록, `cancel_running`, `recheck_cancelling`, `on_task_done`에서 제거)
- [x] 7주차-3 manager: `analyze_with_checkpoints`에 cancelled·deadline 분기(deadline은 loop 밖에서 pin), `run_job`의 Cancelled/TimedOut 저장
- [x] 7주차-4 api: `cancel_job`이 Requested에 `notify_cancel` + 202 `cancelling`
- [x] 실험: 실행 중 취소 → 1청크 안에 cancelled(진행량은 멈춘 지점), `JOB_TIMEOUT_MS=3000` → timed_out, 완료 직전 취소 경합, 통지 누락(tick 경로) 확인

- [x] 메모리 통지가 누락돼도 Manager가 DB의 취소 의도를 주기적으로 다시 읽음 (7주차-4 전 실험 = tick 경로만으로 멈춤)
- [x] 완료·취소·timeout 경합에서 최종 상태가 뒤집히지 않음
- [x] `select!`에서 Future를 유지할지 drop할지와 그 이유 (analysis·deadline은 pin해서 유지, return하면 drop = 중단)

**실험 결과** (청크 50B, 지연 500ms, 간격 1000ms · 상세: [`notes/week-07.md`](../notes/week-07.md))

| 관찰 | 결과 |
|---|---|
| 실행 중 취소 (tick 경로) | 202 `running` → `cancel (tick)` → cancelled 300B, 그 뒤 `file.read` 없음 |
| 실행 중 취소 (명령 경로) | 202 `cancelling` → `cancel (command)` → 4ms 뒤 cancelled 300B |
| 최종 진행량 | 마지막 checkpoint(200B)가 아니라 `rx` 최신값(300B) |
| timeout 3000ms | 3.01초에 timed_out 300B, `cancel_requested=0`, Manager 로그 없음 |
| 완료 직전 취소 (`sleep 8.2`) | 7주차-4 전 succeeded 824B / 후 cancelled 824B (EOF read 전에 취소가 이김) |

**완료 기준:** 취소 요청, 실제 중단, 최종 commit을 구분해서 설명합니다.

---

## 8주차 — DB 장애 처리 ✅

| | 내용 |
|---|---|
| **입력** | MySQL 정지, 느린 쿼리, 연결 끊김 |
| **기능** | 접수·실행 시작 제한, retry 횟수·시간 제한, 결과 불명확 상태 기록 |
| **출력** | `/ready` 503, 접수 503, 관찰 가능한 "저장 대기" 상태 |

**시작 전 관찰 (2026-11-07, 지금 코드 그대로)**

| 실험 | 결과 |
|---|---|
| A `stop mysql` + API | health 200 / ready·GET·POST 503, 모두 약 7ms (DNS 실패 → 패킷을 보내기 전 실패 = 확실히 저장 안 됨) |
| B 실행 중 `stop` 10초 | 분석은 끝까지(824B) 했지만 `finish_succeeded` 1회 실패 → 결과 유실, DB는 `running` 200B로 영원히 남음 (DB는 1초 뒤 복구) |
| C 실행 중 `pause` 15초 | tick마다 `save_progress`가 acquire 3초 대기 → 분석도 3초씩 멈춤 (`file.read total_ms=3007ms`), 밀린 tick 몰아치기, Manager의 claim·list도 3초씩 막힘. 8.5초 Job이 22초 |

**설계 (2026-11-07 결정): timeout은 기다리기를 그만둘 뿐, 보낸 쿼리·commit을 되돌리지 않는다**

| DB 작업 | timeout 뒤 실제로 반영됐을 수 있나 | 다시 해도 안전한가 | 처리 |
|---|---|---|---|
| `list_cancelling` (읽기) | 무관 | ✅ | timeout (8주차-3) |
| `save_progress` (덮어쓰기) | 예 | ✅ 다음 tick이 덮음 | timeout + tick Skip (8주차-2) |
| `finish_*` (version+1) | 예 | ✅ 두 번째는 0행 (fencing) | 예산 안 재시도 (8주차-1) |
| `claim_next_queued` | 예 → 주인 없는 running | 🔶 | timeout + 불명확 warn → 9주차 복구 (8주차-3) |
| `insert_queued` (POST) | 예 → 재전송 시 중복 Job | ❌ | 500 `commit_unknown` + job_id, 503은 "확실히 안 됨" (8주차-4) |

준비됨(Claude): tracing 도입(별도 커밋), 설정 `JOB_FINISH_RETRY_MS`(10000) · `JOB_CHECKPOINT_TIMEOUT_MS`(500) · `DB_OP_TIMEOUT_MS`(1000) · `JOB_DEBUG_COMMIT_DELAY_MS`(0), `save_with_retry` 뼈대(1회 시도)와 `run_job` 호출부(클로저), 테스트 3개(8주차-1 전에는 2개 실패, `start_paused` 가상 시간), checkpoint interval `MissedTickBehavior::Skip`, `InsertError{NotStored, CommitUnknown}`, `AdmitError::CommitUnknown`, `ApiError::CommitUnknown`(500, 본문에 job_id), 실험용 commit 지연.

구현 (TODO 번호 순서):
- [x] 8주차-1 manager: `save_with_retry` (backoff 200ms→×2→최대 2s, 예산 안, Err만 재시도)
  - 실험 B 다시(job-967): stop 중 재시도 5회(200ms→2s) → 6번째에 succeeded 824B (첫 실패 후 5.05s)
- [x] 8주차-2 manager: checkpoint `save_progress`를 timeout으로
  - 실험 C 다시(job-968, pause 15s): checkpoint 500ms timeout × 10, 분석 13.5s(전 22s) → succeeded. 최종 저장 시도 1회가 acquire 3s(예산은 시도 길이를 막지 않음). Manager의 claim·list는 여전히 3s씩 막힘
- [x] 8주차-3 manager: claim·list_cancelling을 timeout으로 (claim은 불명확 warn)
  - 실험 C 다시(job-969): Manager warn 간격 3s → 1s (list·claim 번갈아, 루프는 여전히 쉬지 못함). 연결 대기 중 timeout이라 claim 불명확 warn은 이번엔 오탐, 새 주인 없는 running 없음 (running 1건은 8주차 전 job-964)
- [x] 8주차-4 repository: `insert_queued`가 COMMIT 실패·timeout을 `CommitUnknown`으로
  - 실험(job-970, commit 지연 5s + pause): POST 6.0s 뒤 500 commit_unknown + job_id → unpause 0.13s 뒤 claim, GET 200 running → succeeded. **500을 받았지만 저장·실행됨** (보낸 COMMIT은 소켓 버퍼에 남아 unpause 후 처리)
- [x] 실험: B 다시 → succeeded, C 다시 → 분석이 멈추지 않음, commit 지연 + pause → 500 commit_unknown 뒤 GET 200 (실제 저장됨)
  - claim 불명확 → 주인 없는 running 재현은 생략 (UPDATE 응답 대기 중 timeout만 해당, 실험용 지연이 더 필요). 실물 job-964가 9주차 복구 대상
  - 기록: [`notes/week-08.md`](../notes/week-08.md)

- [x] commit 성공 여부를 모르는 경우와 아예 전송되지 않은 경우를 구분 (begin·INSERT 실패 503 / COMMIT 실패·timeout 500 + job_id)
- [x] SQL Future를 drop해도 서버의 쿼리·commit이 취소됐다고 단정하지 않음 (job-970: timeout 500 뒤 commit·실행됨)
- [x] 자동 재전송으로 인한 중복 실행 경계 기록 (500이면 GET으로 확인 후 재전송. 근본 해결 idempotency key는 범위 밖)

**완료 기준:** health와 ready를 구분하고, 결과 불명확 상태를 숨기지 않습니다.

---

## 9주차 — 재시작 복구 ✅

| | 내용 |
|---|---|
| **입력** | 시작 시점의 DB 상태 |
| **기능** | `queued` → 다시 대기열로 / 이전 `running`·`cancelling` → `failed` + `process_interrupted` / 취소 의도가 있는 `queued` → `cancelled` / 입력 파일이 없으면 `input_missing` |
| **출력** | 영구 `running`이 남지 않은 DB, 완료 이력 보존 |

**설계 (2026-11-08)**

| 시작 시점 DB 상태 | 복구 | 이유 |
|---|---|---|
| `running`·`cancelling` | `failed` + `process_interrupted`, version+1 | 주인(Job task)이 없다. 멈췄다를 확인할 task가 없으므로 cancelling도 cancelled가 아님 (계획서 §4) |
| `queued` + `cancel_requested` | `cancelled`, version+1 | 취소 의도가 저장돼 있다 (지금 코드에서는 생기지 않음 — 방어 규칙) |
| `queued` | 그대로 → Manager가 평소처럼 claim (오래된 순) | 오프셋부터 이어 하지 않고 처음부터 |
| 입력 파일 없음 | 복구에서 보지 않음 → claim 뒤 `failed(input_missing)` | 4주차 실행 경로가 이미 처리 |
| 최종 상태 | 건드리지 않음 | 완료 이력 보존 |

- **owner_id로 거르지 않는다.** HOSTNAME은 컨테이너 재생성마다 바뀌고(지금까지 17개), cargo watch 재시작은 같은 HOSTNAME의 새 프로세스다. 전제(단일 인스턴스, 이전 프로세스는 끝났다) 아래에서 "복구 전의 running은 전부 주인 없음".
- **복구가 claim보다 먼저.** 성공할 때까지 claim하지 않고 매 반복 다시 시도한다 (DB 장애로 시작해도 나중에 수렴). 접수는 받는다.
- **한 transaction + FOR UPDATE.** 로그에 남기는 id 목록 = 실제로 바꾼 행. 멱등이라 결과를 모른 채 실패해도 다시 하면 된다.

준비됨(Claude): `repository::RecoveryReport`, `recover_on_startup` 뼈대(아무것도 안 함), `Manager.recovered` 플래그와 `run()`의 순서(복구 → claim), `Manager::recover` 뼈대(바로 성공 처리).

구현:
- [x] 9주차-1 repository: `recover_on_startup` (transaction, FOR UPDATE, 두 UPDATE, queued 수)
  - 리뷰에서: `tx.commit()` 누락 → drop 시 rollback (로그는 성공, DB는 그대로), ② UPDATE 누락
- [x] 9주차-2 manager: `recover` (timeout, 로그, 실패 시 다음 반복에 재시도). `recovery done`은 늘 찍음 (할 일 없음 ≠ 안 돌았음)
- [x] 실험 0(구현 전, job-972~974): 972·973 `running` v1 300B로 멈춤, 974(queued)는 재시작 뒤 succeeded. **죽은 Job과 새 프로세스의 owner_id가 같음**(1cfa0d6f03d2) → owner_id로 못 가름
- [x] 실험 1(job-975~977): 재시작 8ms 뒤 975·976 `failed(process_interrupted)` v2 300B, `recovery done`(.415) → 977 claim(.421) → succeeded. 964·972·973도 9주차-2 저장 시 정리
- [x] 실험 2(job-978·979, DB stop 중 재시작): recovery failed(DNS, 약 6ms) 39번 1초 간격, claim 없음 → mysqld ready 189ms 뒤 정리. 두 Job은 **분석은 끝났지만 최종 저장 포기**(8주차 예산) → `process_interrupted`로 정리됨
  - 기록: [`notes/week-09.md`](../notes/week-09.md)

- [x] `(status, created_at)` 인덱스로 오래된 Queued부터 재적재 (0001의 `idx_jobs_status_created`, claim의 `ORDER BY created_at, id`)
- [x] 오프셋부터 이어 하기는 하지 않음. 필요하면 새 Job으로 재시도 (진행 컬럼은 마지막 저장값으로 남김)

**완료 기준:** 복구 후 상태가 영구 Running에 남지 않고 완료 이력이 보존됩니다.

---

## 10주차 — 정상 종료 ✅

| | 내용 |
|---|---|
| **입력** | SIGTERM |
| **기능** | ① readiness와 새 접수 차단 ② 대기 Job은 `queued`로 남김 ③ 실행 Job에 유예 시간 ④ 유예 후 취소 요청과 종료 이유 저장 ⑤ task 종료와 DB 반영 확인 후 pool·프로세스 종료 |
| **출력** | 정상 종료된 프로세스, 다음 시작에서 복구 가능한 DB |

**설계 (2026-11-09)**

```
main                                   Manager::run                            Job task
0. term.recv() → shutdown.cancel() ─►  shutdown 팔: shutting_down, 유예 타이머 reset
1. create_job·ready: 503              1. claim 중단 (recovered && !shutting_down)
                                      2. 평소 루프가 끝난 Job 수집 (on_task_done)    스스로 끝나면 succeeded
                                      3. 유예 끝: grace_over.cancel() ──────────►  grace_over 팔 → failed(shutdown)
                                      4. shutting_down && running 빔 → run() 끝
5. timeout(shutdown_wait, manager_task) → server_stop.cancel() → server_task → pool.close() → 끝
```

- **소유권이 경계:** JoinSet과 Job token은 Manager가 소유한다(`run(mut self)`로 move). 기다리기·취소·확인은 Manager 안에서, main은 알리기(token)와 Manager task 기다리기(JoinHandle).
- **스위치 세 개:** `shutdown`(main, 문 닫기) · `grace_over`(Manager, 유예 끝 → 모든 Job) · `server_stop`(main, 마지막에 서버). 사용자 취소 token과 grace_over를 나눠 "왜 멈췄나"를 구분.
- **유예 끝 상태:** `failed` + `error_code='shutdown'` (b안). 9주차 `process_interrupted`와 DB에서 구분된다. 스키마 변경 없음.
- **서버는 마지막에 멈춘다:** `with_graceful_shutdown`이 시작되면 새 연결을 받지 않으므로, 유예 동안 503을 주려면 Manager가 끝난 뒤에 멈춘다.
- **기다리는 시간:** 유예 `SHUTDOWN_GRACE_MS`(5s), main은 유예 + `JOB_FINISH_RETRY_MS`(10s) + 1s = 16s, compose `stop_grace_period` 20s.
- 개발 compose는 PID 1이 `sh`라 `docker compose stop`의 SIGTERM이 앱에 안 닿는다 → 실험은 `pkill -TERM`, 실행 이미지는 11주차.

준비됨(Claude): tokio `signal` feature, `ApiError::ShuttingDown`(503 `shutting_down`), `AppState.shutdown` + `ShutdownSignal`, `create_job`·`ready`의 503, `repository::finish_shutdown`, `ManagerConfig.shutdown_grace`, `Manager.{shutdown, grace_over, shutting_down}`, `manager::new(…, shutdown)`, `JobContext.grace_over`, `JobOutcome::Shutdown` → `run_job`이 `finish_shutdown`, main의 `shutdown` token·`shutdown_wait`, compose `SHUTDOWN_GRACE_MS`·`stop_grace_period: 20s`.

선행 실습: [`signal-lab`](../../signal-lab/notes/signal-token-join.md) (signal, CancellationToken, join, timeout)

구현:
- [x] 10주차-1 main: 신호 등록 → Manager·서버 task → SIGTERM → shutdown.cancel → timeout(Manager) → 서버 멈춤 → pool close
  - 리뷰에서: 신호 등록을 `axum::serve(...).await` 뒤에 둠 → 도달하지 않음. 서버를 task로 넘겨 main을 비움
- [x] 10주차-2 manager: 유예 타이머(pinned Sleep, reset), claim 중단, shutdown 팔, 유예 끝 팔, 종료 조건
- [x] 10주차-3 Job task: grace_over 팔 → `JobOutcome::Shutdown`
- [x] 실험 0(구현 전, job-982): `pkill -TERM` → 로그 없이 사라짐, 재시작 뒤 `process_interrupted` (= `-KILL`과 같음)
- [x] 실험 1(job-985, 5초째 SIGTERM): 유예 중 POST·ready 503 → 3.46초 뒤 succeeded 824B → manager exits → bye (유예 5초를 다 쓰지 않음)
- [x] 실험 2(job-986·987 실행 + 988 대기, 1초째 SIGTERM): 5.003초 뒤 grace over → 두 Job `failed(shutdown)` v2 650B(멈춘 순간 값), 988 queued → 재시작 `queued=1` → succeeded
- [x] 실험 3: 기존 기록과 비교 — SIGKILL 975·976 `process_interrupted` 300B(마지막 checkpoint) vs SIGTERM `shutdown` 650B. error_code로 구분
  - 기록: [`notes/week-10.md`](../notes/week-10.md)

**완료 기준:** 정상 종료와 강제 종료를 구분하고 각각의 DB 상태를 설명합니다.

---

## 11주차 — 실행용 이미지 ✅

| | 내용 |
|---|---|
| **입력** | 소스 |
| **기능** | ① multi-stage 빌드(release) ② non-root 실행 ③ 앱이 PID 1 ④ migrate는 같은 이미지의 다른 바이너리 ⑤ 비밀값은 실행 때 환경 변수로 |
| **출력** | `async-job-lab:local` 이미지, `docker compose stop`으로 정상 종료되는 컨테이너 |

Rust 코드는 바꾸지 않았다. 준비(Claude): `backend/Dockerfile`, `backend/.dockerignore`(허용 목록), `compose.image.yaml`(`compose.yaml` 위에 겹쳐 migrate·backend만 이미지로).

```bash
docker compose -f compose.yaml -f compose.image.yaml up -d --build
```

선행 실습: `build-lab/` (release 최적화와 `black_box`, `include_str!`와 재빌드 조건)

- [x] 이미지 확인: PID 1 `/app/async-job-lab`, `uid=10001(app)`, 앱 5.7MB(debug 20MB)·migrate 2.8MB, 이미지 106MB
- [x] 실험 2(job-989): `docker compose stop` → SIGTERM … `bye`, `Exited (0)`, `failed(shutdown)` 650B — `pkill` 없이 10주차 흐름
- [x] 실험 3(job-990): `docker compose stop -t 3` → 로그가 `waiting`에서 끊김, `Exited (137)` → 재시작 복구 `interrupted=["job-990"]`, `failed(process_interrupted)` 400B(마지막 checkpoint)
  - 기록: [`notes/week-11.md`](../notes/week-11.md)

**완료 기준:** 같은 compose 명령으로 이미지가 재현되고, 비밀값이 이미지에 없으며, `docker compose stop`이 앱의 정상 종료로 이어집니다.

---

## 12주차 — 통합 검증 ✅

| | 내용 |
|---|---|
| **입력** | 실행 이미지로 띄운 스택 |
| **기능** | ① 시나리오 5개를 HTTP·DB·로그 세 증거로 판정 ② N·CPU·P 자원 실험 ③ README |
| **출력** | `backend/scripts/` (lib, scenario 5개, run-all, experiment 3개), README |

Rust 코드는 바꾸지 않았다. 스크립트는 Claude가 준비, 기대값과 판정 원칙은 함께 정함 ("에러가 없나"가 아니라 "나와야 할 것이 나왔나", 타이밍이 정하는 값은 판정하지 않음).

- [x] 시나리오: 취소 15 · 포화 12 · 파일 오류·panic 18 · DB 장애 16 · 종료·복구 21 — 두 번 실행 모두 통과 (`run-all.sh`)
- [x] 자원: N 2→4 기다리는 Job 35s→18s (thread 2개 그대로) / 계산하는 Job N=4에서 Job 하나 0.20→0.28s, CPU 1개 0.60s / P=1 + 긴 transaction → GET 1683ms, ready 503
  - 기록: [`notes/week-12.md`](../notes/week-12.md)

**완료 기준:** 원인과 결과를 Job trace, DB 레코드, HTTP 응답으로 함께 설명합니다.

---

## 코드 메모

| 항목 | 언제 |
|---|---|
| `'\n'`이 들어간 검색 문자열 → `POST /jobs`에서 `pattern_has_newline`(400)으로 거절. `/debug/analyze`와 `LineAnalyzer::new`는 그대로 | 3주차에서 처리 |
| `else` 분기의 `concat`도 `pending` 버퍼 재사용으로 바꿀지 (큰 파일로 측정 후. 2-4는 작은 파일만 사용) | 필요할 때 |
| `Probe`는 Ready의 값(Ok/Err)을 보여 주지 않음 | 필요할 때 |
| `insert_queued`의 `Probe`(tx.begin/insert/commit) — 관찰용으로 남겨 둠. 로그가 많아지면 제거 | 필요할 때 |
| Manager 자체 panic 감시: 10주차부터 종료 때 `timeout(manager_task)`의 `Ok(Err)`로 앎. 실행 중 panic은 여전히 모름 | 필요할 때 |
| `finish_*`가 DB 오류로 실패하면 Job이 `running`으로 남음 → 8주차: 예산(10s) 안 재시도. 예산을 넘기면 다음 시작 때 복구가 `process_interrupted`로 정리 (job-978·979) | 9주차에서 처리 |
| 많은 Job이 동시에 끝나면 pool 크기 1에서 결과 저장이 줄을 섬 (N과 P) | 5주차 |
| `model.rs`의 `validate_v1`~`v3`, `ensure` 실험 코드 (쓰이지 않음 경고) | 정리할 때 |
| 404·405 같은 router 단계 응답은 `{"error": ...}` 형식이 아님 → fallback으로 통일할지 | 필요할 때 |
| 실험 2(MySQL 정지 중 접수)의 오류 원인(DNS 실패/연결 거부)과 응답 시간 기록 | 8주차에서 처리 (DNS 실패 약 7ms) |
| `max_connections(1)`은 포화 실험용 값. 환경 변수로 빼기 | 5주차 |
| `LineAnalyzer::stats()`의 `#[allow(dead_code)]` — 진행량 checkpoint에서 쓰면 제거 (파일 전체 허용은 2-4에서 제거함) | 6주차에서 처리 |
| `rows_affected` 판정은 sqlx-mysql의 `CLIENT_FOUND_ROWS`(matched rows)에 기댐. 드라이버·버전을 바꾸면 재확인 | 의존성 올릴 때 |
| `save_progress`가 false/오류면 로그만 남기고 분석 계속 → 상태가 바뀌었으면 멈출지 (토큰으로 스스로 멈추기) | 9주차 복구 |
| timeout은 분석 시작부터 잼 (queued 대기 시간은 예산 밖). 접수 시각 기준 예산이 필요한지 | 필요할 때 |
| 첫 `tick()`이 즉시 완료돼 시작 직후 0을 저장 → `interval_at`으로 미룰지 | 필요할 때 |
| 실험용 `/debug/*` endpoint를 언제 지우거나 feature로 숨길지 — 11주차 실행 이미지에도 그대로 들어 있음 | 다음 phase |
| handler 응답 형식 통일: Job API는 `error.rs`로 통일. `/debug/*`는 따로(`DebugError`) | 3주차에서 처리 |
| DB 장애 중 Manager가 루프마다 claim 시도 (쉬지 못함) → claim 실패 후 백오프할지 | 필요할 때 |
| 접수(insert+commit)가 Manager 루프 안에서 실행 → COMMIT 대기 동안 Manager 정지 (상한 = `DB_OP_TIMEOUT_MS`) | 필요할 때 |
| 중복 접수 근본 해결: idempotency key (요청 id + UNIQUE) | 범위 밖 |
| claim 불명확 warn 오탐 (연결 대기 timeout도 같은 warn) → acquire와 쿼리 timeout을 나눌지 | 필요할 때 |
| `finish_*` 시도 하나에는 timeout 없음 → 예산이 실제 시간의 상한이 아님 (시도 1회 = acquire 3s) | 필요할 때 |
| 코드의 `TODO(8주차-N)`·`TODO(9주차-N)`·`TODO(10주차-N)` 표식·주석 처리한 옛 코드 정리 | 정리할 때 |
| 복구 실패 warn이 1초마다 (DB 37초 정지에 39줄) → 첫 실패만 warn, 이후 묶거나 backoff | 필요할 때 |
| 결과 유실(계산 끝, 저장 실패)과 중단을 구분 못 함 → 둘 다 `process_interrupted` | 범위 밖 |
| 복구 전에도 `/ready`는 200 (접수는 받고 실행은 안 함) → ready에 복구 완료를 넣을지 (10주차는 종료 중 503만) | 필요할 때 |
| 단일 인스턴스 전제: 인스턴스가 둘이면 복구가 남의 running까지 failed로 → lease/heartbeat | 범위 밖 |
| 유예 중 DB 장애: 멈춘 Job 저장 재시도(10s)와 main 대기(16s)가 맞물림 — 실험 안 함 | 필요할 때 |
| SIGINT(Ctrl+C)도 같은 정리 흐름을 탈지 (지금은 SIGTERM만) | 필요할 때 |
| 실행 이미지에 backend healthcheck 없음 (slim에 curl 없음) → 바이너리에 확인 모드를 넣을지 | 필요할 때 |
| AMD64 이미지 (`--platform linux/amd64`) | 배포 대상이 정해지면 |
| TraceLayer가 모든 5xx를 `ERROR … response failed`로 남김 → 의도한 거절(503 `queue_full`·`shutting_down`)도 ERROR. 503은 warn으로 낮출지 (12주차 포화 시나리오에서 봄) | 다음 phase |
| panic 메시지가 tracing을 거치지 않음 (시각 없는 stderr 두 줄) → panic hook을 tracing으로 | 다음 phase |
| `model.rs` `validate_v1~v3` dead_code 경고 (cargo test에서 보임) | 정리할 때 |
