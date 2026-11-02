# 6주차 기록 — 진행량 checkpoint와 대기 Job 취소

- 기간: 2026-11-02
- 커밋: `2cf7883` 이후 6주차 구현 (이 기록과 함께 커밋)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 6주차

## 이번 주 구현

```
run_job ─ analyze_with_checkpoints
            watch::channel(Stats) ── analyze_file이 청크마다 send_replace(stats)  (DB를 모른다)
            pin!(analysis); interval(JOB_CHECKPOINT_INTERVAL_MS)
            loop select!
              ├─ &mut analysis 완료 → return → finish_succeeded / finish_failed (4주차 그대로)
              └─ tick → let stats = *rx.borrow();  → save_progress(stats)  (version 그대로)

POST /jobs/{id}/cancel ─ parse_external ─ request_cancel (Manager를 거치지 않고 DB에 직접)
   1. UPDATE … WHERE status='queued'                  → Cancelled  (version+1)   → 202 cancelled
   2. UPDATE … WHERE status IN (running, cancelling)  → Requested  (의도만)      → 202 running
   3. SELECT status: 없음 → NotFound(404) / cancelled → AlreadyCancelled(202)
                     succeeded·failed·timed_out → AlreadyFinished(409) / 그 밖 → Unexpected(500)
```

| 함수 | 입력 → 출력 |
|---|---|
| `repository::save_progress` | 진행 컬럼 + `updated_at` UPDATE, `WHERE status='running' AND version=?` → `bool` (0행이면 false) |
| `analyzer::analyze_file` | `progress: Option<&watch::Sender<Stats>>` 추가. `feed` 뒤, `chunk_delay` 앞에서 `send_replace` |
| `manager::analyze_with_checkpoints` | 분석 Future와 tick을 한 task 안에서 `select!`. 저장 실패·0행은 로그 |
| `repository::request_cancel` | 위 3단계 → `CancelOutcome` |
| `api::cancel_job` | `CancelOutcome` → 202 `CancelAccepted{job_id, status, cancel_requested}` / 404 / 409 / 500 `CorruptRow` |

설정: `JOB_CHECKPOINT_INTERVAL_MS` (기본 1000). 새 오류 코드: `job_already_finished` (409).

## 구현하며 막힌 곳

**watch: `send`는 받는 쪽이 없으면 값을 버린다 (6주차-1)**
- 처음에는 `progress.send(stats).ok()`였다. `send`는 receiver가 모두 사라지면 `Err`를 돌려주고 **값을 저장하지도 않는다**. `.ok()`가 그 사실을 지웠다 (4·5주차와 같은 "실패 덮기").
- `send_replace`는 receiver와 상관없이 항상 저장하고 이전 값을 돌려준다. 실패할 일이 없으니 덮을 실패도 없다.
- 알림 위치는 `feed` 뒤, `chunk_delay` 앞. sleep 동안 tick이 오면 "방금 처리한 청크까지"가 보인다.

**잠금 가드를 `.await` 너머로 들고 감 (6주차-2)**
- `match save_progress(…, *rx.borrow(), …).await { … }` → `future returned by run_job is not Send` (`RwLockReadGuard<Stats>`).
- `rx.borrow()`는 값이 아니라 읽기 가드(`watch::Ref`)를 돌려준다. `*`로 복사해도 **임시값인 가드는 문장 끝까지** 산다. match 검사식의 임시값은 match 블록 끝까지라서 `.await`을 지난다.
- `.await` 지점에 살아 있는 값은 Future 상태에 저장된다. std 가드는 `Send`가 아니므로 `run_job` 전체가 `Send`가 아니게 되고, `JoinSet::spawn`(work-stealing 런타임)이 거부한다. 에러가 함수 안이 아니라 **spawn 위치**에서 났다.
- `let stats = *rx.borrow();`로 가드를 별도 문장에서 끝낸다. `Send`가 아니어도 문제다: DB를 기다리는 동안 `send_replace`가 쓰기 잠금을 못 잡고 thread를 막는다. **잠금 가드는 `.await`을 넘기지 않는다.**
- 인라인 포맷 인자는 식별자만 받는다 (`{job.id:?}` 불가) → `let job_id = job.id;`

**404·503 뒤에 숨는 실패 (6주차-3·4)**
- `sqlx::query("…")`는 SQL을 컴파일 때 검사하지 않는다. `cancel_requested = TURE`가 빌드를 통과했다 (실행했다면 queued 취소마다 오류).
- `Some(_) => NotFound`: 행은 있는데 비최종 상태면 404라고 거짓말을 한다. `fetch_optional`의 None(행 없음)과 `JobStatus::parse`의 None(모르는 문자열)을 `and_then`으로 합친 것도 같은 문제.
- `sqlx::Error::Protocol`로 바꿔 돌려보니 `From<sqlx::Error>` → `ApiError::Database` → **503 database_unavailable**이 된다 (Claude가 처음에 500이라고 잘못 설명). "잠시 후 재시도"가 아니라 데이터 문제이므로 `CancelOutcome::Unexpected(String)` → `CorruptRow`(500)로 분리. `sqlx::Error`에는 진짜 DB 오류만 남긴다.

## 실험

공통: `JOB_CHUNK_BYTES=64`, `JOB_CHUNK_DELAY_MS=500`, `sample.log` 824B (13청크, 약 6.5초)

**checkpoint (1초마다 조회)**

```bash
ID=$(curl -s -X POST localhost:3000/jobs -H 'content-type: application/json' -d '{"file":"sample.log","contains":"ERROR"}' | jq -r .job_id); for i in $(seq 1 9); do curl -s localhost:3000/jobs/$ID | jq -c '{status, progress, updated_at}'; sleep 1; done
```

| status | bytes_read | lines | match | updated_at |
|---|---|---|---|---|
| running | 0 | 0 | 0 | 15:59:10.367 |
| running | 128 | 2 | 0 | 11.370 |
| running | 256 | 3 | 0 | 12.370 |
| running | 384 | 5 | 1 | 13.369 |
| running | 512 | 7 | 2 | 14.372 |
| running | 640 | 9 | 2 | 15.367 |
| running | 768 | 11 | 3 | 16.370 |
| succeeded | 824 | 12 | 3 | 16.924 |

- 첫 값 0: `interval`의 첫 `tick()`은 즉시 완료된다.
- 128씩 증가 = 1초에 2청크. `updated_at`이 .367~.372로 고정: `interval`은 시작 시각 기준 격자로 깨어나 저장 시간이 누적되지 않는다.
- 768 → 824: 남은 56B + 지연 500ms 뒤 `analysis` 분기가 끝나 루프 탈출. tick 분기는 함께 버려진다 (별도 task가 남지 않음).
- succeeded에서 progress = 최종값인 이유: `finish_succeeded`의 UPDATE가 진행 컬럼도 함께 쓴다. **cancelled·timed_out·failed에서는 마지막 checkpoint 값(최대 1 간격 늦음)에 멈춘다.** 간격 = DB 쓰기 비용 ↔ 진행량 정확도.

**취소 (N=1: A 실행, B 대기)**

```bash
post() { curl -s -X POST localhost:3000/jobs -H 'content-type: application/json' -d '{"file":"sample.log","contains":"ERROR"}' | jq -r .job_id; }; A=$(post); B=$(post); sleep 1; curl -s -w ' %{http_code}\n' -X POST localhost:3000/jobs/$B/cancel; curl -s -w ' %{http_code}\n' -X POST localhost:3000/jobs/$A/cancel  # … (재취소, 종료 후 취소, 최종 상태, 404/400)
```

| 시나리오 | 응답 | 경로 |
|---|---|---|
| B 대기 중 취소 | 202 `cancelled` | 1단계 |
| A 실행 중 취소 | 202 `running`, `cancel_requested: true` | 2단계 |
| B 재취소 | 202 `cancelled` | 3단계 AlreadyCancelled (멱등) |
| A 종료 후 취소 | 409 `job_already_finished` | 3단계 AlreadyFinished |
| 최종 A | succeeded, `cancel_requested: true`, 824B | 의도만 기록, 아무도 보지 않음 |
| 최종 B | cancelled, progress 0 | 한 번도 시작되지 않음 |
| `job-999999` / `abc` | 404 / 400 | |

- 로그: `admitted job JobId(955) (queued 1/8)` 뒤로 A의 `file.read` 13번과 `SAVED - succeeded`만. **955를 claim한 흔적이 없다.** 취소가 Manager를 거치지 않아도 대기열이 DB 행이라 Manager가 따른다 ("MySQL이 영속 상태의 기준").
- A가 취소 요청을 받고도 succeeded → **취소 요청 ≠ 실제 종료**. 7주차의 출발점.

## 스스로 답해 볼 질문 (완료 기준)

1. 분석 Future를 `select!` 안에서 매번 만들지 않고 `pin!` + `&mut`로 넘기는 이유는? 매번 만들면 무슨 일이 생기나?
2. `select!`에서 tick 분기가 `save_progress`를 `.await`하는 동안 분석은 진행되나? (같은 task, 한 번에 한 분기 본문)
3. `save_progress`가 version을 올리면 `finish_succeeded`는 어떻게 되나?
4. watch에서 `send`와 `send_replace`의 차이는? 중간 값을 놓쳐도 괜찮은 이유는? (mpsc가 아닌 이유)
5. `*rx.borrow()`를 `match` 검사식에 쓰면 왜 `Send` 오류가 나나? 오류는 왜 spawn 위치에서 보고되나?
6. 취소 1단계와 `claim_next_queued`가 경합하면 누가 이기든 일관된 이유는? SELECT 먼저 → UPDATE면 무엇이 깨지나 (TOCTOU)?
7. 실행 중인 Job을 두 번 취소해도 2단계가 0행이 되지 않는 이유는? (`updated_at`, sqlx의 `CLIENT_FOUND_ROWS` → matched rows)
8. 3단계 SELECT가 경합 뒤에 와도 괜찮은 이유는? 그래도 `Unexpected`가 나올 수 있는 경로는?
9. 왜 `Unexpected`는 503이 아니라 500인가?

## 남은 질문

- **`rows_affected`는 matched인가 changed인가:** sqlx-mysql 0.8.6은 handshake에서 `CLIENT_FOUND_ROWS`를 켜서 matched를 돌려준다. 다른 드라이버·클라이언트에서는 기본이 changed다. `rows_affected`로 판정하는 코드는 이 전제에 기대고 있다.
- **progress의 순간 정확도:** 조회 스냅샷은 최대 1 간격 늦다. `updated_at`이 그 시각을 알려 준다. 응답에 "checkpoint 시각"이라는 의미를 더 분명히 할지?
- **`save_progress`가 false/오류일 때:** 지금은 로그만 남기고 분석을 계속한다. 상태가 바뀌었다면(예: 7주차 취소 확정, 9주차 복구) 멈춰야 하나?
- **첫 tick의 0 저장:** 해롭지 않지만 불필요한 DB 쓰기. `interval_at(now + period, …)`으로 미룰지?
- **5주차에서 넘어온 것:** P=1 비교, pool 부족이 무제한 task 대기로 번지지 않는지 (8주차 DB 장애와 함께).

## 다음 주 목표

7주차: 실행 중인 Job을 실제로 멈춘다. `CancellationToken`을 `analyze_with_checkpoints`의 `select!`에 분기로 추가하고, 멈춘 것을 확인한 뒤 `cancelled`를 확정한다. job timeout으로 `timed_out`도 같은 경로로 처리한다.
