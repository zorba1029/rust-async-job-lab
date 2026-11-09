# 10주차 기록 — 정상 종료 (SIGTERM)

- 기간: 2026-11-09
- 커밋: `0e1094e`(9주차) 이후 10주차 구현 (이 기록과 함께 커밋)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 10주차
- 선행 실습(lab 밖): [`signal-lab/notes/signal-token-join.md`](../../signal-lab/notes/signal-token-join.md) — signal, CancellationToken, join, timeout

## 큰 그림 — 9주차와 무엇이 다른가

```
9주차: 죽은 "뒤에" 뒤처리     SIGKILL ─(정리 기회 없음)─► 다음 프로세스의 복구가 짐작으로 기록 (process_interrupted)
10주차: 죽기 "전에" 스스로 정리 SIGTERM ─► 문 닫기 → 기다리기 → 유예 끝에 멈추기 → 확인 → 종료
                                          (Job task가 직접 기록: succeeded 또는 failed(shutdown))
```

`docker compose stop`, 배포, 재시작은 먼저 SIGTERM을 보내고 유예 시간 뒤에 SIGKILL을 보낸다.
SIGTERM은 프로그램이 "받겠다"고 등록할 수 있는 신호라서 정리할 기회가 있다. SIGKILL은 등록할 수 없다 → 9주차 복구가 마지막 안전망.

## 이번 주 진행 방식 (처음 바꿔 본 순서)

1. 복습 → 2. **먼저 그려 보기(직접)** → 3. 짚기 → 4. **이번 주의 Rust(lab 밖 실습)** → 5. lab 구현·실험·노트

### 2. 먼저 그려 본 종료 흐름과 짚은 곳

| 빈칸 | 내 답 | 짚은 것 |
|---|---|---|
| 가장 먼저 할 일 | running 작업 완료 | 그 전에 **문 닫기**. 특히 **claim 중단** — 안 막으면 A가 끝나 자리가 날 때 C를 claim한다 |
| 새 POST /jobs | 거절, 또는 queued로 저장 | 둘 다 말이 된다. 계획서는 거절(503) + /ready 503 |
| queued C | 그대로 둔다 | ✅ 다음 시작 때 처음부터 실행 |
| running A, B | 마무리, 안 되면 현 상태 유지 | "현 상태 유지" = DB에 running → 9주차 장면. 유예 끝에 **취소하고 Job이 직접 이유를 저장** |
| 끝나도 되는 시점 | DB 저장 완료 후 | ✅ |

두 번째로 그린 것(도구를 어디에 붙일까)은 **전부 main에 몰렸다.** signal-lab은 main이 JoinSet과 token을 다 들고 있었기 때문이다.
lab에서는 `Manager::run(mut self)`가 Manager를 통째로 가져가고 `tokio::spawn`으로 task에 넘어간다 →
main은 Manager의 JoinSet·Job token에 손댈 수 없다(컴파일러가 막는다). **소유권이 곧 설계의 경계**가 됐다:
기다리기·취소·확인은 Manager 안에서, main은 알리기(token)와 Manager task 기다리기(JoinHandle).

처음엔 "SIGTERM → mpsc 채널"을 떠올렸다. mpsc는 받는 쪽이 하나인 편지라서, 알아야 할 곳이 여럿(서버·Manager·Job들)이고
늦게 들어도 놓치면 안 되는 종료 신호에는 "켜지면 꺼지지 않는 스위치"(CancellationToken)가 맞다. (받는 쪽이 하나면 mpsc도 된다.)

### 4. 이번 주의 Rust (signal-lab)

| 실습 | 본 것 |
|---|---|
| 등록 안 함 | `terminated`, exit 143. 로그·Drop·DB 저장 없음 (= job-982) |
| 등록 + `select!` | 정리 후 정상 종료, exit 0 |
| 등록만 하고 안 기다림 | SIGTERM 무시 → SIGKILL(137)만 통함 |
| cancel 뒤 바로 main 끝 | `stopping` 0개 또는 1개(운) — JoinSet drop이 task를 abort |
| `join_next` | 모두 정리 후 `all workers done`. 늦게 온 자식 token은 태어날 때부터 취소됨 |
| `timeout(N, join)` | 정리는 동시에 → 걸리는 시간은 합이 아니라 최댓값. N이 짧으면 잘림 |

## 설계

```
main                                   Manager::run                            Job task
0. term.recv() → shutdown.cancel() ─►  shutdown 팔: shutting_down=true, 유예 타이머 reset
1. create_job·ready: 503              1. claim 중단 (recovered && !shutting_down)
                                      2. 평소 루프가 끝난 Job 수집 (on_task_done)    스스로 끝나면 succeeded
                                      3. 유예 끝: grace_over.cancel() ──────────►  grace_over 팔 → failed(shutdown)
                                      4. shutting_down && running 빔 → run() 끝
5. timeout(shutdown_wait, manager_task) → server_stop.cancel() → server_task → pool.close() → bye
```

- **스위치 세 개:** `shutdown`(main → 문 닫기) · `grace_over`(Manager → 유예 끝, 모든 Job) · `server_stop`(main → 마지막에 서버)
- **유예 끝 상태:** `failed` + `error_code='shutdown'`. 9주차 `process_interrupted`와 DB에서 구분된다. 사용자 취소(`cancelled`)와도 섞이지 않는다.
- **시간:** 유예 `SHUTDOWN_GRACE_MS` 5s · main의 Manager 대기 = 유예 + `JOB_FINISH_RETRY_MS` 10s + 1s = 16s · compose `stop_grace_period` 20s

## 이번 주 구현

| 위치 | 누가 | 하는 일 |
|---|---|---|
| main (10주차-1) | 직접 | 신호 등록(맨 앞) → Manager·서버를 task로 → `term.recv()` → `shutdown.cancel()` → `timeout(16s, manager_task)` → `server_stop.cancel()` → `pool.close()` |
| `Manager::run` (10주차-2) | 직접 | pinned 유예 타이머(1년 뒤로 만들고 종료 때 `reset`), claim 중단, shutdown 팔, 유예 끝 팔, 종료 조건 |
| `analyze_with_checkpoints` (10주차-3) | 직접 | `ctx.grace_over.cancelled()` 팔 → `JobOutcome::Shutdown(최신 진행량)` |
| `create_job`·`ready` 503, `ApiError::ShuttingDown` | 준비 | 문 닫기 |
| `repository::finish_shutdown`, `JobOutcome::Shutdown` → `run_job` | 준비 | failed + shutdown + 진행량, version+1 |
| tokio `signal` feature, `SHUTDOWN_GRACE_MS`, `stop_grace_period: 20s` | 준비 | 설정 |

## 구현하며 막힌 곳

- **`axum::serve(...).await` 뒤에 신호 등록을 뒀다.** `.await`는 그 Future가 끝날 때까지 다음 줄로 가지 않고,
  서버 Future는 서버가 멈춰야 끝난다 → 등록 코드에 영영 도달하지 않아 SIGTERM은 여전히 OS가 바로 끝냈다.
  signal-lab에서는 worker를 spawn해서 main이 비어 있었다. lab도 **서버를 task로 넘겨야 main이 신호를 기다릴 수 있다.**
- **같은 이름 재사용:** 신호 수신기를 `shutdown_wait`(16초 Duration)와 같은 이름으로 `let` → 앞의 값을 가린다(shadowing). `term`으로.

## 실험

`JOB_CHUNK_DELAY_MS=500` → Job 하나 약 8초, 유예 5초. 신호 보내는 시점으로 두 경우를 만들었다.
(개발 compose는 PID 1이 `sh -c cargo watch`라 `docker compose stop`의 SIGTERM이 앱에 안 닿는다 → `pkill -TERM`으로 앱에 직접)

### 실험 0 — 구현 전 (job-982)

`pkill -TERM` → 신호 뒤 로그 0줄 → 재시작 후 복구가 `failed / process_interrupted`, 300B. **정상 종료 요청인데 `-KILL`과 같았다.**

### 실험 1 — 유예 안에 끝남 (5초째 SIGTERM, job-985)

```
17:16:06.507  SIGTERM received → stop claiming … running=1 grace=5s
   (+1초)     POST 503 · ready 503
17:16:09.964  job-985 final state saved outcome=succeeded 824B   ← 신호 3.46초 뒤
17:16:09.964  no running jobs, manager exits → manager finished → bye
```
- Job이 끝까지 돌고 **결과를 저장한 뒤** 프로세스가 내려갔다 (9주차 978·979는 계산하고도 잃었다).
- 기다린 시간은 유예 5초가 아니라 3.46초 — `running`이 비는 순간 끝난다 (sleep이 아니라 join).
- 유예 중에도 503으로 답했다 — 서버를 마지막에 멈춘 덕분.

### 실험 2 — 유예를 넘김 (1초째 SIGTERM, job-986·987 실행 + 988 대기)

```
17:49:56.122  SIGTERM → stop claiming … running=2
17:50:01.125  grace period over, stopping running jobs running=2   ← 정확히 5.003초
17:50:01.132  job-986 outcome=shutdown 650B   (cancel 7ms 뒤)
17:50:01.135  job-987 outcome=shutdown 650B
17:50:01.136  manager exits → bye                                   ← 신호부터 5.02초
```
| id | status | error_code | version | bytes |
|---|---|---|---|---|
| 986 | failed | shutdown | 2 | 650 |
| 987 | failed | shutdown | 2 | 650 |
| 988 | queued | NULL | 0 | 0 |

재시작 → `recovery done interrupted=0 cancelled=0 queued=1` → 988 claim → succeeded 824B.

- `grace_over.cancel()` 한 번으로 두 Job이 함께 멈췄다 (각자 clone을 들고 있다).
- 진행량 650B는 마지막 checkpoint가 아니라 **멈춘 순간의 최신 값**(watch `*rx.borrow()`, 7주차와 같은 경로).
- claim 중단 덕분에 988은 실행되지 않고 queued로 남았다 → 재시작 뒤 정상 실행. 정상 종료였으니 복구가 정리할 running은 0.

### 실험 3 — 정상 종료와 강제 종료의 DB 상태 (완료 기준)

| 종료 방식 | Job | DB | 누가 기록 | 진행량 |
|---|---|---|---|---|
| SIGTERM, 유예 안에 끝남 | 985 | `succeeded` | Job task | 824 (완료) |
| SIGTERM, 유예 넘김 | 986·987 | `failed` / **`shutdown`** | Job task | 650 (멈춘 순간) |
| SIGTERM, 처리 없음(구현 전) | 982 | `failed` / `process_interrupted` | 다음 프로세스 복구 | 300 (마지막 checkpoint) |
| SIGKILL | 975·976 (9주차) | `failed` / **`process_interrupted`** | 다음 프로세스 복구 | 300 (마지막 checkpoint) |
| 어느 경우든 queued | 974·977·988 | `queued` → 재시작 뒤 실행 | | |

`error_code`만 보고 정상/강제 종료를 구분할 수 있고, 진행량이 정확한지도 함께 알 수 있다.

## 질문과 답

**1. SIGTERM을 등록하지 않으면 왜 `-KILL`과 같아지나?**
SIGTERM의 기본 동작이 "그 자리에서 종료"다. 등록하지 않으면 OS가 기본 동작대로 끝내므로 Rust 코드는 한 줄도 더 돌지 않는다(실험 0, signal-lab TODO 1). 등록하면 기본 동작이 꺼지고 `term.recv()`를 깨우는 사건이 된다.

**2. 왜 서버를 task로 띄웠나?**
`axum::serve(...).await`는 서버가 멈출 때까지 돌아오지 않는다. main이 그 줄에 묶이면 신호를 기다릴 수 없다(막힌 곳). spawn해서 main을 비워 두는 것은 signal-lab에서 worker를 spawn한 것과 같다.

**3. 왜 "기다리기·취소·확인"이 main이 아니라 Manager에 있나?**
`run(mut self)` + `tokio::spawn`으로 Manager(JoinSet, Job token 포함)는 Manager task의 소유가 된다. main은 그것에 손댈 수 없다. 소유한 쪽이 그 일을 한다. main은 token으로 알리고 JoinHandle로 끝났나만 본다.

**4. 왜 서버를 Manager가 끝난 뒤에 멈추나?**
`with_graceful_shutdown`이 시작되면 새 연결을 받지 않는다. 바로 멈추면 유예 중의 요청은 503이 아니라 연결 거부를 받고, 클라이언트는 "죽었나?"와 구분할 수 없다. 실험 1에서 유예 중 POST·ready가 503을 받은 것이 이 순서 덕분이다.

**5. Manager는 유예 시간을 어떻게 "기다리나"?**
따로 기다리지 않는다. 평소 루프가 그대로 돌며 `join_next_with_id` 팔(`on_task_done`)이 끝난 Job을 수집하고, 루프 맨 위에서 `shutting_down && running.is_empty()`이면 끝낸다. 한 팔 안에서 기다리면 다른 팔이 멈춘다(signal-lab TODO 2) → **루프 자체가 기다리기**다. 그래서 실험 1은 5초가 아니라 3.46초에 끝났다.

**6. shutdown 팔에 `if !self.shutting_down`이 없으면?**
이미 취소된 token의 `cancelled()`는 매번 바로 Ready다(늦게 온 worker 9). 조건이 없으면 shutdown 팔이 매 반복 즉시 골라져 루프가 헛돌고, 유예 타이머도 매번 다시 reset되어 영영 울리지 않는다.

**7. 유예 타이머를 왜 loop 전에 "1년 뒤"로 만들어 두고 reset하나?**
`select!`가 반복마다 같은 타이머를 이어서 기다리려면 loop 밖에서 한 번 만들어 pin해야 한다(signal-lab의 deadline). 그런데 종료 전에는 울리면 안 되므로 먼 미래로 만들고, 종료가 시작될 때 `as_mut().reset(now + G)`로 당긴다. `if self.shutting_down` 조건이 종료 전에는 이 팔을 꺼 둔다.

**8. 사용자 취소 token과 grace_over를 하나로 합치면 무엇을 잃나?**
어느 팔이 깨어났나로 "왜 멈췄나"를 구분한다. 합치면 `shutdown`이 `cancelled`에 섞여 "사용자가 취소함"과 "서버가 내려감"을 DB에서 구분할 수 없다.

**9. 유예 끝 상태를 왜 `cancelled`가 아니라 `failed` + `shutdown`으로 했나?**
사용자는 취소를 요청하지 않았다(`cancel_requested=false`). `shutdown`이면 실험 3의 표처럼 정상 종료(`shutdown`)·강제 종료(`process_interrupted`)·사용자 취소(`cancelled`)가 모두 구분된다. `error_code`는 자유 문자열이라 스키마 변경도 없다.

**10. main이 Manager를 16초까지만 기다리는 이유는? 넘기면?**
멈춘 Job의 최종 저장은 DB 장애 시 최대 10초 재시도한다(8주차). 유예 5초 + 10초 + 여유 1초. 넘기면 경고를 남기고 끝낸다 — 저장하지 못한 Job은 running으로 남아 다음 시작 때 9주차 복구가 정리한다. compose는 그보다 긴 20초를 기다린 뒤 SIGKILL한다.

## 남은 질문

- **개발 compose의 PID 1:** `sh -c "cargo install … && cargo watch …"`가 PID 1이라 `docker compose stop`의 SIGTERM이 앱에 닿지 않는다 → 20초 뒤 SIGKILL. 앱이 PID 1인 실행 이미지(11주차)에서 `docker compose stop`으로 다시 확인.
- **유예 중 DB 장애:** 멈춘 Job의 저장이 재시도 예산(10s)을 다 쓰면 main의 16초와 맞물린다. 실험하지 않았다.
- **SIGINT(Ctrl+C):** 지금은 SIGTERM만 받는다. 로컬에서 `cargo run`할 때 Ctrl+C도 같은 정리 흐름을 탈지.
- **Manager 감시:** `timeout(manager_task)`의 `Ok(Err)`로 Manager panic을 이제 종료 때는 알 수 있다. 실행 중 panic은 여전히 모른다.
- **handler 확인과 접수 사이의 틈:** `is_cancelled()` 확인 직후 SIGTERM이 오면 그 Job은 queued로 저장될 수 있다 — 다음 시작 때 실행되므로 허용.

## 다음 주 목표

11주차: 실행용 이미지. 멀티스테이지 Dockerfile, non-root, ARM64. 앱이 PID 1이 되면 `docker compose stop` → SIGTERM → 이번 주의 정상 종료가 그대로 동작하는지 확인한다.
