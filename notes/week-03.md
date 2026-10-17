# 3주차 기록 — 접수와 조회 API, 저장 경계

- 기간: 2026-10-17
- 커밋: `55abfae` (KST 저장 결정) 이후 3주차 구현 (이 기록과 함께 커밋)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 3주차

## 이번 주 구현

| 함수 | 입력 → 출력 |
|---|---|
| `JobStatus::as_str` / `parse` | 상태 ↔ DB 문자열 (`"timed_out"` 등, `CHECK` 제약과 같은 값) |
| `JobId::to_external` / `parse_external` | `JobId(42)` ↔ `"job-42"`. `job-042`, `job-+42`는 거절 |
| `CreateJobRequest::validate` | `{file, contains}` → `Ok` / `invalid_path`, `empty_pattern`, `pattern_has_newline`, `field_too_long` |
| `repository::insert_queued` | `NewJob` → `begin` → `INSERT` → `commit` → `JobId` |
| `repository::get_job` | `JobId` → `Option<JobRow>` |
| `POST /jobs` | JSON → **commit 뒤에만** 202 `{"job_id","status"}` / 400 / 503 |
| `GET /jobs/{id}` | `job-1` → 200 `JobView` / 400 / 404 / 503 |
| `error.rs` | 모든 Job API 오류를 `{"error": code}`로 통일 (`JsonRejection` 포함) |
| `clock.rs` | KST 기준 `now_kst()`, 응답용 `with_kst_offset()` |

테스트 35개 (analyzer 25, model 7, clock 3).

## 결정

- **시각은 KST로 저장한다.** 처음에는 UTC 저장으로 시작했지만, 지금은 시간 변환이 학습 핵심이 아니고 DB를 직접 볼 때 헷갈리지 않게 하려고 바꿨다.
  - 현재 시각은 `clock::now_kst()`만 쓴다. DB와는 `NaiveDateTime`(값은 KST)으로만 주고받는다.
  - sqlx 세션과 MySQL 서버 모두 `time_zone=+09:00`. sqlx 문서 경고대로 이 설정에서는 `DateTime<Utc>`가 9시간 어긋난다.
  - `0001` migration 주석의 "UTC"는 고치지 않았다. 적용된 migration은 checksum 때문에 수정할 수 없다.
  - 대화에서 정리한 것: 배치가 "한국 기준 하루"를 찾을 때 중요한 것은 **경계**를 한국 기준으로 정하는 것이다. UTC로 저장해도 경계만 변환하면 결과는 같다. 다른 지역이 생기면 다시 검토한다.
- 런타임 `query`/`query_as`, 명시적 `begin`/`commit`, 접수 시 경로 **형식만** 검사(파일 존재는 실행 때 `input_missing`).

## 구현하며 막힌 곳

- **`validate`에서 검사 대상 인자:** `resolve_input_path(input_dir, input_key)`의 두 번째 인자가 검사 대상인데, 처음에는 `file`을 첫 인자에, 그다음에는 `contains`를 두 번째 인자에 넘겼다. 검색어 `"ERROR"`가 경로로도 유효해서 정상 요청 테스트는 우연히 통과했다.
- **`&&`와 `||`:** "두 필드 중 하나라도 255자 초과"인데 `&&`로 써서 둘 다 넘을 때만 거절됐다.
- **INSERT 괄호 누락:** 컴파일은 되고, 실행하니 MySQL이 1064를 돌려줬다. 클라이언트에는 503 `database_unavailable`로 보였다. 런타임 쿼리의 대가.

## 확인한 동작과 근거

| 실험 | 결과 |
|---|---|
| 정상 접수 → 조회 | 202 `job-1` → 200, 진행량 0, 시각 `+09:00` |
| 오류 경우 | 400 `invalid_path`·`empty_pattern`·`invalid_json`·`invalid_job_id`, 404 `job_not_found` |
| backend 재시작 후 조회 | 같은 내용 (밀리초까지) |
| MySQL 정지 중 접수 | 503 `database_unavailable`, 행 없음 |
| pool(크기 1) 포화 중 접수 | 503, 3.008초, 행 없음 |
| 다음 정상 접수 | `job-3` (실패한 접수는 번호를 쓰지 않음) |

**Probe** (정상 접수 한 건, 총 36ms)

| 단계 | poll | 시간 |
|---|---|---|
| `tx.begin` | 4 | 3ms |
| `tx.insert` | 3 | 16ms (처음 보는 SQL이라 PREPARE 왕복이 더해진 것으로 추정) |
| `tx.commit` | 2 | 6ms (InnoDB 로그 fsync) |

- pool 포화 때는 `tx.begin`만 3,005ms 뒤 Ready(값은 `PoolTimedOut`)였고 insert·commit은 실행되지 않았다. 같은 코드가 연결이 있느냐로 1,000배 차이.
- 시각 교차 확인: HTTP `date` 13:51:11 GMT = DB `created_at` 22:51:11.208 = API `22:51:11.208+09:00`. `now_kst()`가 밀리초 아래를 잘라 두어 DB 값과 메모리 값이 같다.

## 수명과 소유권

- **`tx: Transaction`:** `begin`부터 `commit`까지 pool의 연결 하나를 소유한다. 그동안 pool은 그 연결을 다른 요청에 줄 수 없다 (pool 크기 1이면 `/ready`도 기다린다).
- **`commit(self)`:** transaction을 소비한다. commit한 뒤 다시 쿼리를 보낼 수 없다 (2주차 `finish(self)`와 같은 패턴). commit 전에 `?`로 빠지면 drop되며 rollback되고 연결이 pool로 돌아간다.
- **`execute(&mut *tx)`:** Transaction을 역참조해 안의 연결을 빌려 쓴다 (1주차 `&mut *conn`과 같은 모양).
- **`req`와 `new_job`:** `.await`를 넘어 살아 있으므로 handler Future 상태 안에 저장된다. `new_job`은 `req`의 문자열을 빌리므로(`&str`) `req`보다 오래 살 수 없다. 이 Future는 worker를 옮겨 다니므로 `Send`여야 한다.
- **`last_insert_id`:** 같은 연결의 값이라 동시 요청과 섞이지 않는다. commit 전에 받아 둔 결과에서 읽지만, commit이 실패하면 `?`로 빠지므로 commit되지 않은 id를 내보내지 않는다.

## 남은 질문

- **응답과 DB의 불일치:** commit은 성공했는데 응답이 유실되면 클라이언트는 503으로 알지만 Job은 있다 → 8주차.
- **재시도 구분:** 같은 요청을 다시 보내면 새 Job이 생긴다 → idempotency key (후속).
- 실험 2의 오류 원인(DNS 실패/연결 거부)과 응답 시간을 기록하지 않았다 → 8주차에 다시.
- 404·405 같은 router 단계 응답은 `{"error": ...}` 형식이 아니다. 통일할지.
- `JobStatus::parse`와 `as_str`이 표를 두 벌 갖는다 (테스트가 지켜 줌). `ALL`로 하나로 합칠지.
- cargo watch가 `backend/PLAN.md` 같은 문서 변경에도 재시작한다 → 감시 대상을 `src`, `migrations` 등으로 좁힐지.

## 다음 주 목표

4주차: Job Manager와 Job task를 분리한다. DB의 Queued를 골라 조건부 UPDATE로 Running으로 바꾸고, 2주차 분석을 실행한 뒤 결과와 Succeeded를 같은 transaction으로 저장한다. HTTP 요청이 끝나도 작업이 계속되는지 확인한다.
