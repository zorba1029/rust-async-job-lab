# 8주차 기록 — DB 장애 처리

- 기간: 2026-11-07 ~ 2026-11-08
- 커밋: `4760652`(tracing 준비) 이후 8주차 구현 (이 기록과 함께 커밋)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 8주차

## 핵심 원칙

**timeout은 "기다리기를 그만둔다"일 뿐, 보낸 쿼리나 commit을 되돌리지 않는다** (계획서 §3).
그래서 DB 작업마다 "timeout 뒤에 DB에 반영됐을 수 있나, 다시 해도 안전한가"를 따로 정했다.

| DB 작업 | timeout 뒤 반영됐을 수 있나 | 다시 해도 안전한가 | 처리 |
|---|---|---|---|
| `list_cancelling` (읽기) | 무관 | ✅ | timeout, 다음 tick에 다시 (8주차-3) |
| `save_progress` (덮어쓰기) | 예 | ✅ 다음 tick이 덮음, version 조건 | timeout + tick `Skip` (8주차-2) |
| `finish_*` (version+1) | 예 | ✅ 두 번째는 0행 (fencing) | 예산 안 재시도 (8주차-1) |
| `claim_next_queued` | 예 → 주인 없는 running | ❌ 다시 하면 **다음** Job을 집음 | timeout + 불명확 warn → 9주차 복구 (8주차-3) |
| `insert_queued` COMMIT | 예 → 재전송하면 중복 Job | ❌ | 500 `commit_unknown` + job_id (8주차-4) |

## 이번 주 구현

curl 한 번이 지나가는 순서대로:

```
POST /jobs ─ admit (Manager 루프 안)
   insert_queued: begin → INSERT → [JOB_DEBUG_COMMIT_DELAY_MS] → COMMIT (timeout DB_OP_TIMEOUT_MS)
     ├─ begin/INSERT 실패  → NotStored     → 503 database_unavailable   (COMMIT 안 보냄 = 확실히 안 됨, 다시 보내도 됨)
     └─ COMMIT 오류/timeout → CommitUnknown → 500 {"error":"commit_unknown","job_id":"job-N"}  (GET으로 확인)

Manager 루프
   start_ready_jobs: claim (timeout 1s) → Elapsed면 warn "result unknown, job may be left running without owner task" → break
   tick: list_cancelling (timeout 1s)   → Elapsed면 warn, 다음 tick

Job task: analyze_with_checkpoints
   tick (MissedTickBehavior::Skip) → save_progress (timeout 500ms) → Elapsed면 warn "checkpoint timed out, skipped"
                                     (같은 task라 이 .await 동안 분석은 poll되지 않는다 → 멈추는 시간에 상한)
run_job: save_with_retry(JOB_FINISH_RETRY_MS, || finish_*(…))
   Ok(true|false) → 그대로 (DB가 답했다)
   Err            → warn "final save failed, retrying" attempt=n delay=… → sleep → delay×2 (최대 2s)
   예산 소진      → error "final save gave up, result lost, left running"
```

| 함수 | 입력 → 출력 |
|---|---|
| `manager::save_with_retry` | `budget`, `FnMut() -> Fut` → `Result<bool, sqlx::Error>`. `tokio::time::Instant` 기준 deadline, 다음 대기가 deadline을 넘으면 마지막 오류 반환 |
| `repository::insert_queued` | `commit_timeout`, `debug_commit_delay` 추가 → `Result<JobId, InsertError>` (`NotStored` / `CommitUnknown{job_id, reason}`). job_id는 COMMIT 전에 `last_insert_id`로 |
| `Manager::admit` | `InsertError` → `AdmitError::{Database, CommitUnknown}` + warn |
| `ApiError::CommitUnknown` | 500, 본문에 `job_id` (`ErrorBody`의 `skip_serializing_if`) |
| `Manager::start_ready_jobs`·`recheck_cancelling` | `timeout(db_op_timeout, …)` → `Ok(Ok)` / `Ok(Err)` / `Err(Elapsed)` |
| `analyze_with_checkpoints` tick 분기 | `timeout(checkpoint_timeout, save_progress)` + `MissedTickBehavior::Skip` |

설정 (기본값): `JOB_FINISH_RETRY_MS`=10000, `JOB_CHECKPOINT_TIMEOUT_MS`=500, `DB_OP_TIMEOUT_MS`=1000, `JOB_DEBUG_COMMIT_DELAY_MS`=0(실험용).
준비(별도 커밋 `4760652`): `println!` → `tracing` (KST 타이머, `RUST_LOG`, `request`/`manager`/`job{job_id}` span).
테스트: `#[tokio::test(start_paused = true)]` 3개 (재시도 후 성공 / `Ok(false)`는 재시도 안 함 / 예산 안에서 포기). dev-dependency로 tokio `test-util`.

## 구현하며 막힌 곳

**manager.rs가 커밋 상태로 되돌아감**
- 스켈레톤을 넣은 뒤 manager.rs만 `git status`에서 사라지고 TODO가 없어졌다 (main.rs가 새 필드를 써서 빌드 7개 오류). 원인은 확인 못 함(실수로 restore/checkout 추정). 스켈레톤을 다시 넣었다.
- 교훈: 작업 단위가 클 때 "스켈레톤 커밋"을 먼저 해 두면 되돌아가도 복구가 쉽다.

**`Elapsed`를 `error = %e`로 찍음 (8주차-3)**
- `Elapsed`의 Display는 `deadline has elapsed`뿐이라 메시지의 "timed out"을 반복할 뿐이다. `timeout = ?db_op_timeout`처럼 **얼마를 기다렸는지**를 남겼다.

**`Result`가 두 겹 (8주차-2·3·4)**
- `timeout(d, fut)`의 결과는 `Result<fut의 Output, Elapsed>`. 바깥은 "시간 안에 끝났나", 안쪽은 "쿼리가 성공했나". `Ok(Ok(..))` / `Ok(Err(e))` / `Err(_elapsed)`를 그대로 match하는 것이 가장 읽기 쉬웠다 (`map_err().and_then()` 체인보다).

**로그 문구 오타 (`retryig`)**
- 로그는 grep의 키다. 문구가 틀리면 운영 중 검색에서 빠진다.

## 실험

공통: `JOB_CHUNK_BYTES=50`, `JOB_CHUNK_DELAY_MS=500`, `sample.log` 824B (약 8.5초), checkpoint·poll 간격 1초, `DB_ACQUIRE_TIMEOUT_MS=3000`

**시작 전 관찰 (8주차 코드 전)**

| 실험 | 결과 |
|---|---|
| A `stop mysql` + API | health 200 / ready·GET·POST 503, 모두 약 7ms. DNS 실패 = 패킷을 보내기 전 실패 → 확실히 저장 안 됨 |
| B 실행 중 `stop` (job-964) | 분석은 끝까지 했지만 `finish_succeeded` 1회 실패 → **결과 유실, `running` 200B로 영원히 남음** (DB는 1초 뒤 복구) |
| C 실행 중 `pause` 15초 (job-965) | `save_progress`가 tick마다 acquire 3초 → 분석도 3초씩 멈춤, 밀린 tick 몰아치기, Manager claim·list도 3초씩. 8.5초 Job이 22초 |

**실험 B 다시 — `stop` 7초 (job-967, 8주차-1·2 후)**

| 시각 | 사건 |
|---|---|
| 23:04 ~ 06 | `checkpoint timed out` 500ms × 3 — mysql이 **종료하는 중**(stop 3.8s): 연결은 되지만 응답 없음 |
| 23:06.5 ~ 09.5 | `checkpoint save failed` DNS 실패 — 컨테이너가 사라진 뒤 (즉시 실패) |
| 23:09.537 ~ 12.577 | `final save failed, retrying` attempt 1~5, delay 200ms → 400ms → 800ms → 1.6s → 2s |
| 23:14.587 | **`final state saved` succeeded 824B** (첫 실패 후 5.05s) |

- `stop`도 한 가지 장애가 아니다: **종료 중(응답 없음 = pause와 같음) → 사라짐(즉시 실패)** 두 단계를 지난다.
- 분석 시간 10.0s = 8.5s + 500ms × 3. 멈추는 시간에 상한이 생겼다.

**실험 C 다시 — `pause` 15초**

| | 8주차 전 (job-965) | 8주차-2 후 (job-968) | 8주차-3 후 (job-969) |
|---|---|---|---|
| checkpoint | tick마다 3s, 몰아치기 | 500ms timeout × 10, Skip | 같음 |
| 분석 시간 | 22s | **13.5s** | 13.5s |
| Manager claim·list | 3s씩 | 3s씩 (`pool timed out`) | **1s씩** (`timed out … timeout=1s`) |
| 최종 저장 | — | attempt 1이 acquire 3s → attempt 2에서 saved | 같음 (unpause 0.3s 뒤 saved) |
| 결과 | — | succeeded | succeeded |

- **재시도 예산은 "다음 시도를 시작할지"만 정한다.** 시도 하나는 acquire_timeout(3s)을 꽉 채울 수 있어서 실제 총 시간은 예산보다 길어질 수 있다.
- 응답의 `updated_at`(29.669)과 실제 저장(31.240)이 1.6s 다르다: `now`는 **그 시도를 시작한 시각**이다 (연결 대기 시간만큼 차이).
- Manager는 pause 동안 한 번도 쉬지 못했다: 루프 앞 claim(1s) → 이미 와 있는 tick → list(1s) → 반복. 나아진 것은 한 번 막히는 길이(접수 요청이 기다리는 최대 시간 약 6s → 약 2s).
- claim 불명확 warn은 이번에는 **오탐**이었다: 연결 대기 중 timeout이라 UPDATE를 보내지 않았다. DB의 running 1건은 8주차 전 job-964뿐 (새 주인 없는 running 없음).

**실험 D — COMMIT 지연 5s + pause (job-970, 8주차-4 후)**

| 시각 | 사건 |
|---|---|
| 34:26.128 | INSERT (`created_at`), `debug delay before commit 5s` |
| ~34:28.1 | `pause mysql` |
| 34:31.135 | COMMIT 보냄 → 응답 없음 |
| 34:32.139 | `commit timed out after 1s` → warn `job may or may not be stored` |
| 34:32.140 | **POST 500** `{"error":"commit_unknown","job_id":"job-970"}` (6019ms) |
| ~34:32.2 | `unpause` |
| **34:32.274** | **`job started job-970`** — unpause 0.13s 뒤 claim |
| 34:34.304 | GET 200 running 200B |
| 34:40.857 | succeeded 824B |

- **500을 받았지만 저장되고 실행까지 됐다.** pause는 mysqld 프로세스만 얼린다. 커널 TCP 스택은 살아 있어 COMMIT 패킷은 소켓 버퍼에 들어갔고, unpause 후 처리됐다.
- 8주차-4 전이었다면 503 `database_unavailable`("확실히 안 됨, 다시 보내도 됨")이었다 → 클라이언트가 다시 보내면 **같은 분석이 두 번** 돈다.
- 5s 지연 동안 Manager 루프 전체가 `insert_queued`에 붙잡혀 있었다 (접수는 Manager 안에서 한다). 접수가 Manager를 막는 상한 = `commit_timeout`.
- TraceLayer는 5xx를 자동으로 `ERROR response failed`로 남긴다: 우리 warn(원인) + TraceLayer error(결과)가 같은 요청 span에 묶인다.

**재현하지 않은 것: claim 결과 불명확 → 주인 없는 running**
- claim은 트랜잭션 없이 SELECT → 조건부 UPDATE(autocommit). 불명확해지는 것은 **UPDATE 응답 대기 중** timeout뿐이다 (연결 대기·SELECT 중이면 남는 것 없음).
- 재현하려면 UPDATE 직후 pause가 필요해 실험용 지연을 하나 더 둬야 한다 → 생략. 같은 모양의 실물(job-964: `running`, v1, 200B, task 없음)이 이미 있다 → 9주차 복구 대상.

## 스스로 답해 볼 질문 (완료 기준)

1. "commit 결과를 모른다"와 "아예 보내지 않았다"는 각각 어느 단계의 실패인가? 왜 503과 500으로 나눴나?
2. `timeout`이 SQL Future를 drop하면 DB의 쿼리·commit도 취소되나? (job-970)
3. `finish_*`는 재시도해도 되고 claim은 안 되는 이유는? (version fencing vs "다음 Job을 집는다")
4. `save_with_retry`가 Future가 아니라 Future를 만드는 클로저를 받는 이유는?
5. `Ok(false)`를 재시도하지 않는 이유는?
6. 재시도 예산 10초가 실제로는 더 길어질 수 있는 이유는? 재시도 동안 실행 자리(N)는?
7. checkpoint를 timeout으로 버려도 괜찮은 이유는? drop된 `save_progress`가 나중에 DB에서 실행되면?
8. `MissedTickBehavior::Skip`이 없으면 pause 뒤에 무엇이 일어나나?
9. `stop`과 `pause`는 클라이언트(sqlx) 입장에서 어떻게 다르게 보이나? (DNS 실패 7ms vs 응답 없음)
10. 503을 받은 클라이언트와 500 `commit_unknown`을 받은 클라이언트는 각각 무엇을 해야 하나?

## 남은 질문

- **Manager가 DB 장애 동안 쉬지 못함:** 루프마다 claim을 시도한다. 실패하면 다음 tick까지 claim을 쉬는(백오프) 장치가 필요한가?
- **접수가 Manager 안에서 실행:** COMMIT을 기다리는 동안 Manager의 다른 일(완료 수집, 취소)이 멈춘다. 접수를 handler 쪽으로 빼면? (5주차의 "Q를 정확히 지킨다"와 맞바꿈)
- **중복 접수의 근본 해결:** idempotency key (클라이언트가 붙이는 요청 id + UNIQUE 제약) → 같은 요청을 다시 보내면 같은 job_id. 이번 범위 밖.
- **시도 하나의 길이:** `finish_*` 한 번에도 timeout을 걸면 예산이 실제 시간의 상한이 된다 (fencing이라 안전). 필요한가?
- **claim 불명확 warn의 오탐:** 연결 대기 timeout과 UPDATE 응답 대기 timeout을 구분할 수 있나? (acquire를 따로 timeout, 그다음 쿼리를 따로)
- **`finished_at`의 의미:** 시도 시작 시각이다 (commit 시각 아님). 문서에 적어 둘지.
- **5주차에서 넘어온 것:** P=1 비교, pool 부족이 무제한 task 대기로 번지지 않는지.

## 다음 주 목표

9주차: 재시작 복구. 프로세스가 죽었다 살아나면 `queued`는 다시 실행하고, 이전 인스턴스의 `running`/`cancelling`(job-964 같은 주인 없는 Job)은 `failed(process_interrupted)`로 정리한다.
