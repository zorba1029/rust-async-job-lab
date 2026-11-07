# 7주차 기록 — 실행 중 취소와 timeout

- 기간: 2026-11-02 ~ 2026-11-07
- 커밋: `706318f` 이후 7주차 구현 (이 기록과 함께 커밋)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 7주차

## 이번 주 구현

curl 한 번이 지나가는 순서대로:

```
POST /jobs/{id}/cancel ─ cancel_job
   request_cancel 2단계: running → cancelling (cancel_requested=TRUE, version 그대로)
   → Requested면 manager.notify_cancel(job_id)  (try_send: 힌트. 가득 차면 로그만)
   → 202 {"status":"cancelling"}               (요청을 받았다 ≠ 멈췄다)

Manager
   ├─ Cancel 명령 → cancel_running(id, "command") ─┐  빠른 경로
   └─ tick → recheck_cancelling                    │  통지 누락 대비 (tokens가 비면 DB를 읽지 않음)
            → list_cancelling(owner_id)            │
            → cancel_running(id, "tick") ──────────┤
                                                   └► tokens[id].cancel()  (처음 한 번만 로그)

Job task: analyze_with_checkpoints  loop select!
   ├─ &mut analysis      → Succeeded / Failed
   ├─ tick               → save_progress (cancelling도 허용)
   ├─ token.cancelled()  → return Cancelled(*rx.borrow())  ┐ return = pin된 analysis drop
   └─ &mut deadline      → return TimedOut(*rx.borrow())   ┘ = 분석이 실제로 멈춤
run_job: finish_succeeded / finish_failed / finish_stopped(Cancelled | TimedOut)
   모두 WHERE status IN ('running','cancelling') AND version = ?  → 먼저 확정한 쪽이 이긴다
on_task_done: tasks와 tokens에서 제거
```

| 함수 | 입력 → 출력 |
|---|---|
| `repository::request_cancel` 2단계 | running/cancelling → `cancelling` + `cancel_requested` (version 그대로) |
| `repository::finish_succeeded`·`finish_failed`·`save_progress` | WHERE를 `status IN ('running','cancelling')`로 넓힘 |
| `repository::finish_stopped` | `final_status`(Cancelled·TimedOut만, 그 밖은 panic), 진행 컬럼, version+1 → `bool` |
| `repository::list_cancelling` | `owner_id`의 cancelling Job id 목록 |
| `Manager::spawn_job` | `CancellationToken` 생성 → clone은 `tokens`, 원본은 `run_job` |
| `Manager::cancel_running` | `if let Some(t) = tokens.get(&id) && !t.is_cancelled()` → `cancel()` + 로그. 없으면 무시 |
| `Manager::recheck_cancelling` | tokens가 비면 return → `list_cancelling` → `cancel_running(…, "tick")` |
| `Manager::on_task_done` | 정상·panic 모두 `tokens.remove` |
| `manager::analyze_with_checkpoints` | loop 밖에서 `sleep(timeout_ms)` pin → `select!`에 cancelled·deadline 분기 → `JobOutcome` |
| `api::cancel_job` | `Requested` → `notify_cancel` → 202 `cancelling` |

설정: `JOB_TIMEOUT_MS` (기본 60000). Job 생성 때 `timeout_ms` 컬럼에 저장되고 claim에서 읽는다. 의존성: `tokio-util 0.7.18`. 인프라: MySQL을 `127.0.0.1:3307`에 공개 (DataGrip 등 호스트 DB 도구용).

## 구현하며 막힌 곳

**WHERE를 한 곳만 넓힘 (7주차-0)**
- 처음에는 `request_cancel`만 running → cancelling으로 바꿨다. `finish_*`·`save_progress`는 여전히 `status='running'`이라, cancelling이 된 Job은 어떤 최종 저장도 0행이 된다 → **cancelling에 영원히 갇힌다**.
- 상태를 하나 더하면 그 상태에서 나가는 모든 전이의 WHERE를 같이 고쳐야 한다.

**토큰을 넣기만 하고 빼지 않음 (7주차-2)**
- `spawn_job`에서 등록, `cancel_running`·`recheck_cancelling`은 구현했지만 `on_task_done`에서 제거가 빠졌다.
- 끝난 Job의 토큰이 쌓이고(누수), `recheck_cancelling`의 "비었으면 return"이 한 번도 동작하지 않는다(매 tick SELECT). 두 TODO는 짝이다.
- 정상 종료 분기는 `tasks.remove`의 결과를 버리고 있었다 → `if let Some((job_id, _)) = …`로 job_id를 얻는다.

**`let Some(a, b)` vs `let Some((a, b))`**
- `Option<(JobId, u32)>`의 `Some`은 칸이 하나(튜플)다. 괄호 한 겹이 빠지면 패턴 자체가 실패해 변수가 생기지 않는다 → "다음 줄에서 변수를 모른다"가 let-else의 scope 문제처럼 보였다.
- let-else로 묶은 변수는 **다음 줄부터 블록 끝까지** 산다 (`if let`은 `{}` 안에서만). 그래서 `else`는 반드시 빠져나가야 한다.

**스타일**
- 부수효과만 내는 `Option::map` → `if let` (clippy `option_map_unit_fn`). 중첩 if는 edition 2024 let chain으로 합침 (`collapsible_if`).

## 실험

공통: `JOB_CHUNK_BYTES=50`, `JOB_CHUNK_DELAY_MS=500`, `sample.log` 824B (17청크, 약 8.5초), checkpoint·poll 간격 1초

**실험 1: 실행 중 취소 (`sleep 2.5` 뒤 cancel)**

| | 7주차-3까지 (job-958, tick 경로) | 7주차-4 후 (job-962, 명령 경로) |
|---|---|---|
| 취소 응답 | 202 `running` | 202 `cancelling` |
| 토큰을 누른 경로 | `cancel job-958 (tick)` | `cancel job-962 (command)` |
| 첫 조회 | `cancelling` 200B (46.040) | 바로 `cancelled` |
| 요청 → 확정 | 수백 ms (tick 대기, 최악 약 1초) | 토큰 cancel 후 4ms |
| 최종 | cancelled, v2, 300B | cancelled, v2, 300B |

- 취소 로그 뒤로 그 Job의 `file.read`가 **한 줄도 없다** → analysis Future가 drop됐다 (멈춘 척이 아님).
- 최종 300B > 마지막 checkpoint 200B: 멈출 때 저장하는 값은 `rx`의 **최신값**이다. week-06의 예측("cancelled·timed_out은 마지막 checkpoint에 멈춘다")은 틀렸다 — 그것은 Job task가 아닌 다른 경로가 확정할 때(9주차 복구 등)의 이야기다.
- 결과는 같고 지연만 다르다: **통지는 빠르게 하는 힌트, 정확성은 DB + tick이 보장**한다. 7주차-3까지의 실험이 곧 "통지 누락 시 tick 경로" 실험이다.

**실험 2: timeout (`JOB_TIMEOUT_MS=3000`)**

| Job | 시작 | timed_out | 걸린 시간 | bytes_read |
|---|---|---|---|---|
| 959 | 51.320 | 54.331 | 3.011s | 300 |
| 960 | 47.474 | 50.482 | 3.008s | 300 |

- `manager: cancel` 로그 없음, `cancel_requested=0`: Manager·토큰과 무관하게 Job task 안의 `deadline`이 혼자 멈췄다.
- 멈춘 뒤 경로는 취소와 같다 (`return` → drop → `finish_stopped`). 차이는 `final_status` 하나 → `finish_stopped`가 상태를 인자로 받는 이유.
- `timeout_ms`는 행에 저장된다: env를 되돌려도 959는 3000으로 남는다. env 변경은 `restart`가 아니라 `up -d`(재생성)로 반영된다.

**실험 3: 완료 직전 취소 (`sleep 8.2`, 완료는 약 8.5초)**

| | 7주차-4 전 (job-961) | 7주차-4 후 (job-963) |
|---|---|---|
| 응답 | 202 `running` | 202 `cancelling` |
| 로그 | `cancel` 없음 → `SAVED - succeeded` | `cancel job-963 (command)` → 6ms 뒤 `SAVED - cancelled` |
| 최종 | **succeeded** 824B, `cancel_requested: true` | **cancelled** 824B, `cancel_requested: true` |

- 961: tick을 기다리는 사이 분석이 끝나 `finish_succeeded`가 먼저 확정. `on_task_done`이 토큰을 지운 뒤라 tick도 할 일이 없었다 (tokens 비어 return, 설령 읽어도 `list_cancelling`에 없음).
- 963: 마지막 청크(24B)를 읽고 `chunk_delay` 500ms를 쉬는 도중 취소 도착. 분석 Future는 다음 read에서 `n == 0`(EOF)을 봐야 끝나므로 아직 Pending → 취소 분기가 이겼다. **"데이터를 다 읽었다" ≠ "분석이 끝났다".**
- 어느 쪽이든 최종 상태는 하나이고 뒤집히지 않는다. 202는 "취소했다"가 아니라 "취소 요청을 받았다" → 클라이언트는 GET으로 최종 상태를 확인한다.

**DB에 남은 모양** (`id, status, version, cancel_requested, bytes_read, timeout_ms`)

```
963 cancelled  2 1 824 60000   실행 중 취소 (명령 경로, EOF 직전)
962 cancelled  2 1 300 60000   실행 중 취소 (명령 경로)
961 succeeded  2 1 824 60000   취소 요청했지만 완료가 먼저 확정
959 timed_out  2 0 300  3000   deadline
958 cancelled  2 1 300 60000   실행 중 취소 (tick 경로)
956 succeeded  2 1 824 60000   토큰은 눌렸지만 select! 분기 없음 (7주차-2 시점)
955 cancelled  1 1   0 60000   대기 중 취소 (실행 안 됨 → v1)
```

- version은 최종 전이 때만 올라간다: 생성 v0 → claim v1 → 최종 v2. cancelling은 이름만 바뀌므로 v1 그대로 → Job task가 들고 있는 version으로 `finish_*`가 맞는다.

## 스스로 답해 볼 질문 (완료 기준)

1. 취소 **요청**, 실제 **중단**, 최종 **확정**은 각각 언제, 어디서 일어나나? (DB cancelling / analysis drop / `finish_stopped` commit)
2. `CancellationToken`의 clone은 새 토큰인가? Manager의 `cancel()`이 Job task의 `cancelled()`를 어떻게 깨우나?
3. `cancel()`은 Job task를 즉시 멈추나? JoinSet의 `abort()`와 무엇이 다른가? abort하면 `finish_stopped`를 부를 기회가 있나?
4. `deadline`을 loop 안에서 매번 만들면? `token.cancelled()`는 매번 만들어도 되는 이유는? (상태가 Future 안 vs 토큰 안)
5. `return JobOutcome::Cancelled(*rx.borrow())`는 왜 6주차 같은 `Send` 오류가 나지 않나?
6. 왜 `request_cancel` 다음에 `notify_cancel`인가? 순서를 바꾸면, 또는 통지가 유실되면 무엇이 남나?
7. `notify_cancel`이 실패(채널 가득)해도 202인 이유는? 대기 중 확정(`Cancelled`)에는 왜 알리지 않나?
8. `cancel_running`에서 토큰이 없는 경우는 언제 생기나? 왜 오류가 아닌가?
9. 완료와 취소가 같은 순간 준비되면 `select!`는 무엇을 고르나? 어느 쪽이든 틀리지 않은 이유는?
10. cancelling 전이가 version을 올리면 무엇이 깨지나?
11. job-961(succeeded)과 job-963(cancelled 824B)은 버그인가?

## 남은 질문

- **timeout은 어디서부터 재나:** 지금은 `analyze_with_checkpoints` 시작부터. queued로 기다린 시간은 예산에 들어가지 않는다. 사용자가 보는 "요청 후 N초"와 다르다. 접수 시각(`created_at`) 기준 예산이 필요한가?
- **`save_progress`가 false/오류면:** 지금은 로그만 남기고 계속한다. 다른 경로가 확정했다면(9주차 복구) 멈춰야 하나? 토큰을 하나 더 두면 Job task가 스스로 멈출 수 있다.
- **분석 Future drop과 blocking read:** drop은 다음 `.await` 지점에서만 효과가 있다. `spawn_blocking`에 넘어간 read 한 번은 끝까지 돈다 (청크가 크면 멈추기까지 그만큼 늦다).
- **취소 의도의 영속성:** 재시작 뒤 cancelling으로 남은 Job은? (9주차: 이전 running/cancelling → 정리)
- **5주차에서 넘어온 것:** P=1 비교, pool 부족이 무제한 task 대기로 번지지 않는지 (8주차 DB 장애와 함께).

## 다음 주 목표

8주차: DB 장애 처리. 연결 끊김, pool 소진, rollback, "commit 결과를 모르는" 경우를 실험하고, 접수·실행·최종 저장 각 단계에서 무엇을 응답하고 무엇을 남기는지 정한다.
