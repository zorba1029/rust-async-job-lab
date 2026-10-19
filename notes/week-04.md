# 4주차 기록 — Job Manager와 실행

- 기간: 2026-10-18 ~ 10-19
- 커밋: `868d4cb` (cargo fmt) 이후 4주차 구현 (이 기록과 함께 커밋)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 4주차

## 이번 주 구현

```
POST /jobs ─ commit ─► 202 (요청 끝)
     └─ notify_queued ─► Manager::run (서버 시작 때 spawn한 task 1개)
                          ├─ start_ready_jobs: 자리(N)가 있으면 claim_next_queued (queued → running)
                          ├─ spawn_job: JoinSet에 run_job 등록, tasks에 (task id → job id, version)
                          └─ on_task_done: 정상이면 tasks에서 제거, panic이면 failed(task_panicked)
run_job: resolve_input_path → analyze_file → finish_succeeded / finish_failed → 결과 로그
```

| 함수 | 입력 → 출력 |
|---|---|
| `repository::claim_next_queued` | owner_id, now → 오래된 Queued 1개 SELECT → 조건부 UPDATE → `Option<ClaimedJob>` |
| `repository::finish_succeeded` | `ClaimedJob`, `Stats` → tx: `running → succeeded` UPDATE + `job_results` INSERT → `bool` |
| `repository::finish_failed` | id, version, error_code → `running → failed` UPDATE → `bool` |
| `repository::get_result` | id → `Option<Stats>` (`job_results`) |
| `manager::run_job` | `ClaimedJob`, `JobContext` (둘 다 소유) → 분석 → 최종 저장 → 로그 |
| `Manager::start_ready_jobs` | — → `running.len() < max_running`인 동안 claim → spawn |
| `Manager::on_task_done` | `join_next_with_id` 결과 → `tasks` 정리, panic이면 Manager가 대신 `failed` 기록 |
| `Manager::run` | `select!`: 통지 / 1초 tick / task 완료 |
| `create_job` | commit 뒤 `manager.notify_queued(id)` (`try_send`, 실패해도 202) |
| `0002` migration | `job_results` (`job_id` PK·FK, `ON DELETE CASCADE`) |

설정: `MAX_RUNNING_JOBS`(N, 기본 2), `JOB_CHUNK_BYTES`, `JOB_CHUNK_DELAY_MS`, `JOB_DEBUG_PANIC_PATTERN` (compose 환경 변수, `.env`)
cargo watch 감시 대상을 `src`, `migrations`, `Cargo.toml`, `build.rs`로 좁혔다 (문서·fixtures 변경으로 재시작하지 않게).

## 구현하며 막힌 곳

**SQL (실행해야 드러남)**
- `claim_next_queued`: `SET … version + 1` — `version = ` 누락 (1064)
- `get_result`: `query_as::<_, JobRow>`로 3개 컬럼을 받음. 행이 없을 때는 디코딩하지 않아 `Ok(None)`으로 **정상처럼 보이다가**, 첫 Job이 성공한 순간부터 그 조회만 `ColumnNotFound`(503)가 된다. tuple `(u64, u64, u64)`로 해결.
- `finish_succeeded`에서 네 가지가 겹침:
  - `started_at = ?`: 완료 시각을 시작 시각 칸에 덮어씀 (오류 없이 틀린 데이터)
  - `?` 7개에 `.bind` 5개 (`id`, `version` 누락)
  - `.execute(pool)`: transaction 밖의 다른 연결에서 실행. pool 크기 1이면 tx가 가진 연결을 자기 자신이 기다려 3초 뒤 `PoolTimedOut`. pool이 커도 UPDATE만 먼저 commit되어 "succeeded와 결과를 함께 확정"이 깨진다.
  - `INSET` 오타

**Rust**
- `run_job`: `Some(&job.contains.as_str())` → `Option<&&str>`. `&` 한 겹 과다.
- `run_job`: `let _ =`로 저장 결과(`Result<bool, sqlx::Error>`)를 버림 → 저장이 실패해도 흔적이 없고 Job은 영원히 `running`. `let _ =`는 `unused_must_use` 경고를 일부러 끄는 문법.
- `run_job`: `let mut saved_stats = Stats::default()` → 실패한 Job도 `Ok(true)`라 "SAVED Stats{0,0,0}"로 성공처럼 찍힘. `(saved, what)`을 함께 돌려주는 방식으로 해결.
- `start_ready_jobs`: `todo!()`를 남긴 채 아래에 구현 (도달 불가), `clock::new_kst` 오타, 오류 로그에 원인 `{e}` 없음.
- `on_task_done`: `finish_failed` 호출을 **문자열로 출력**만 함, `get`(지우지 않음), 못 찾으면 가짜 값 `(JobId(0), 0)`으로 계속 진행.

반복된 패턴: **"없음"이나 "실패"를 기본값·무시로 덮으면, 그 값이 진짜처럼 다음 단계로 흘러간다** (`Stats::default()`, `JobId(0)`, `let _ =`).

## 확인한 동작과 근거

**Manager가 죽었을 때 (구현 전 `todo!()`)**
- Manager task가 panic해도 서버는 계속 동작 (`POST` 202, `GET` 200).
- 하지만 `JoinHandle`을 버렸기 때문에 아무도 모른다. Job은 영원히 `queued`. → "조용한 실패"

**쌓여 있던 Job (`job-1`~`job-7`)**
- Manager가 정상으로 뜬 16:13:02에 **통지 없이** DB만 보고 74ms 안에 모두 처리. id(= `created_at`) 순서, 동시에 2개씩.
- 모두 `version 2`(0 → 1 → 2), `owner_id = da7e4c2fb5ce`(컨테이너 hostname).

**Manager를 깨운 세 가지 사건**

| Job | 접수 → 시작 | 깨운 분기 |
|---|---|---|
| `job-8` (통지 미구현) | 909ms | 1초 tick |
| `job-9` (통지 구현) | 9ms | `rx.recv()` |
| `job-14` (자리 대기) | 앞 Job 종료 7ms 뒤 | `join_next_with_id` |

**실험** (`JOB_CHUNK_BYTES=50`, `JOB_CHUNK_DELAY_MS=500` → Job 하나 약 8.5초, N=2, W=2)

| 실험 | 결과 |
|---|---|
| A. 요청 종료 후 | 접수 0.04초. 1초 시점 `running`(진행량 0, `result: null`), **분석 도중 `/ready` 200**(3.7ms, pool 크기 1). 8.57초 뒤 `succeeded` |
| B. 동시 3개 | 1초: 2개 `running` + 1개 `queued`. 앞 둘이 08.957에 끝나고 셋째가 08.964에 시작. 전체 약 17.1초 |
| C. 없는 파일 | 접수 202 → `failed` `input_missing`, 5ms |
| D. panic | `__panic__` Job은 3ms 만에 `failed` `task_panicked`, 같이 넣은 Job은 8.56초 뒤 `succeeded` |

- 실험 A에서 Job이 DB 연결을 빌린 것은 claim과 최종 저장 두 번, 각각 수 ms뿐이었다.
- 실험 B에서 두 Job이 같은 밀리초(08.957)에 끝났다. pool 크기 1이라 두 `finish_succeeded`는 차례로 실행됐을 것.
- `job-15` 다음이 `job-18`: id는 연속이라고 가정하지 않는다.

## 스스로 답해 볼 질문 (완료 기준)

먼저 코드를 보지 않고 답해 본 뒤 확인한다. 답은 각 함수 위의 주석에 정리했다 (`manager.rs`의 `run`, `start_ready_jobs`, `on_task_done`, `run_job`, `repository.rs`의 `claim_next_queued`, `finish_succeeded`, `get_result`, `api.rs`의 `create_job`).

1. `run_job(job: &ClaimedJob, …)`처럼 빌린 값을 받으면 `JoinSet::spawn`이 왜 거절하나? (`'static`)
2. `run_job`이 만드는 Future는 왜 `Send`여야 하나? (2주차 `file.read` 로그의 thread)
3. `select!`에서 진 분기의 Future(`rx.recv()`, `tick.tick()`, `join_next_with_id()`)가 drop돼도 메시지·tick·task 결과를 잃지 않는 이유는?
4. `if !self.running.is_empty()` 조건이 없으면 무슨 일이 생기나?
5. `finish_succeeded`에서 UPDATE를 INSERT보다 먼저 하는 이유는? 순서를 바꾸면 `rows_affected == 0`일 때 무엇을 되돌려야 하나?
6. `claim_next_queued`가 `SELECT … FOR UPDATE`나 transaction 없이도 안전한 이유는?
7. 분석하는 동안 transaction을 열어 두면 무엇이 문제인가? (pool 크기 1, 실험 A의 `/ready`)
8. `notify_queued`를 `insert_queued` **앞**에 두면 무엇이 잘못될 수 있나?
9. Job task가 panic해도 Manager 루프와 다른 Job이 계속 도는 이유는? Manager 자체가 panic했을 때와는 무엇이 달랐나?

**일부러 망가뜨려 보기** (결과를 먼저 예상하고 실행)
- `finish_succeeded`의 `execute(&mut *tx)` → `execute(pool)`
- `select!`의 `if !self.running.is_empty()` 삭제
- `on_task_done`의 `remove` → `get`, panic Job 여러 번
- `notify_queued`를 `insert_queued` 앞으로

## 남은 질문

- **Manager 자체의 감시:** Manager가 panic하면 아무도 모르고 Job이 처리되지 않는다. `JoinHandle`을 버리지 않고 감시할지, 죽으면 프로세스를 내릴지 → 10주차 종료 처리와 함께.
- **W와 N:** `MAX_RUNNING_JOBS=10`, worker 2개로 10개가 동시에 도는지 아직 확인하지 않았다.
- **N과 P(pool):** 많은 Job이 동시에 끝나면 pool 크기 1에서 결과 저장이 줄을 선다 → 5주차.
- **진행량:** 실행 중 `progress`가 0이다 → 6주차 checkpoint.
- **저장 실패:** `finish_*`가 DB 오류로 실패하면 Job은 `running`으로 남는다 → 9주차 재시작 복구.
- **재시작 시 `running`:** backend를 다시 만들면 `owner_id`가 바뀐다. 이전 인스턴스의 `running`을 어떻게 판단할지 → 9주차.

## 다음 주 목표

5주차: 실행 수 N, 대기 수 Q, 명령 채널, DB pool P의 한도를 분리한다. 포화되면 접수를 503으로 거절하고, DB 대기열에서도 backlog가 무한히 늘지 않게 한다.
