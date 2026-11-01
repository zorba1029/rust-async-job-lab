# 5주차 기록 — 한도 분리 (N · Q · C · P)

- 기간: 2026-11-01
- 커밋: `2cf4d4c` 이후 5주차 구현 (이 기록과 함께 커밋)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 5주차

## 이번 주 구현

설계 A안: **접수를 Manager가 한다.** handler는 Manager에게 묻고 답을 기다린다.

```
POST /jobs ─ validate ─ ManagerHandle::admit(req)
               tx.try_reserve() ── 채널 가득 → 503 admission_busy        (C)
               permit.send(Admit{req, reply: oneshot})
                    └─► Manager::run ─ Manager::admit
                          count_queued >= Q → Err(QueueFull)            (Q)
                          else insert_queued (commit) → Ok(job_id)
                        reply.send(result)  (실패 = 요청한 쪽이 사라짐 → 로그)
               reply_rx.await ── RecvError → 503 manager_unavailable
             202 { job_id }      다음 반복의 start_ready_jobs가 바로 claim (N)
```

| 함수 | 입력 → 출력 |
|---|---|
| `repository::count_queued` | pool → `SELECT COUNT(*) … WHERE status='queued'` → `u64` (covering index `idx_jobs_status_created`, `Using index`) |
| `ManagerHandle::admit` | `AdmitRequest` → `try_reserve` → oneshot → `permit.send` → `reply_rx.await` → `Result<JobId, AdmitError>` |
| `Manager::admit` | `AdmitRequest` → count → Q 확인 → `insert_queued` → `Result<JobId, AdmitError>` + 로그 `admitted job … (queued n/Q)` |
| `Manager::run`의 Admit 분기 | `admit` 결과를 `Result` 그대로 `reply.send`. 실패하면 `requester gone` 로그 |
| `create_job` | `manager.admit(…).await?` (`State(pool)` 제거). `?`가 `From<AdmitError> for ApiError`로 503을 만든다 |

| 한도 | 환경 변수 (기본) | 지키는 곳 |
|---|---|---|
| N 실행 | `MAX_RUNNING_JOBS` (2) | Manager `running.len()` |
| Q 대기 | `MAX_QUEUED_JOBS` (8) | Manager가 접수할 때 DB의 queued 수 |
| C 접수 대기 | `ADMIT_CHANNEL_CAPACITY` (16) | handler의 `try_reserve` |
| P pool | `DB_MAX_CONNECTIONS` (4), `DB_ACQUIRE_TIMEOUT_MS` (3000) | sqlx pool |

새 오류 코드 (모두 503): `queue_full`, `admission_busy`, `manager_unavailable`.
시작 로그에 한도가 찍힌다: `limits: N(max_running)=2 Q(max_queued)=8 C(admit_channel)=16 P(db_pool)=4 acquire_timeout=3s`

## 구현하며 막힌 곳

**`?`와 Result가 두 겹일 때**
- `reply_rx.await??`가 컴파일되지 않았다. 바깥 오류 `RecvError`를 `AdmitError`로 바꿀 `From`이 없다. → `.map_err(|_| AdmitError::ManagerGone)??`
  - 첫 `?`는 `RecvError`만(Manager가 답 없이 `reply`를 drop), 두 번째 `?`는 Manager가 보낸 `QueueFull`/`Database`를 **그대로** 반환한다.
  - 주석에 "AdmitError든 RecvError든 ManagerGone으로 취급"이라고 썼던 것은 틀린 설명이었다. 그렇게 동작했다면 `queue_full`이 `manager_unavailable`로 바뀌었을 것.
- `Manager::run`에서 `self.admit(req).await?`가 컴파일되지 않았다 (`run`은 `()`를 반환). 컴파일됐더라도 틀린 코드다.
  - `QueueFull` 한 번에 Manager 루프가 끝나, 이후 모든 접수가 `manager_unavailable`이 된다.
  - `reply.send`까지 가지 않아 handler는 `QueueFull` 대신 `RecvError`를 받는다.
  - **Manager에게 `AdmitError`는 처리할 오류가 아니라 전달할 값이다.** `?`는 "이 함수가 실패를 책임진다"는 표시이므로 handler 쪽(`ManagerHandle::admit`, `create_job`)에서만 쓴다.
- 회신 채널의 타입이 `oneshot::Sender<Result<JobId, AdmitError>>`라서 `Ok`일 때 `job_id`만 보낼 수는 없다. 실패도 값으로 보내야 handler가 이유를 구분할 수 있다.

**실패를 다른 실패로 덮기 (4주차와 같은 패턴)**
- `Manager::admit`에서 DB 오류를 `.map_err(|_| AdmitError::QueueFull)`로 바꿨다. MySQL이 꺼져도 클라이언트는 "큐가 찼다"를 받는다. → `.map_err(AdmitError::Database)` (tuple variant는 그 자체가 함수)
- `reply.send`의 `Err(e)`를 버렸다. `e`는 오류가 아니라 **전달하지 못한 회신 자체**다. `Ok(job_id)`였다면 Job은 이미 commit되어 실행된다. 되돌리지 않고 id를 로그로 남긴다.

**측정 도구 (Claude의 실수)**
- 첫 집계에 `4 	503`이라는 본문 없는 줄이 나왔다. curl이 본문과 `-w`를 두 번에 나눠 쓰는데, 30개 프로세스의 출력이 한 파이프에서 섞인 것이다. 서버에는 본문 없는 503이 없다.
- 한 줄을 변수에 모았다가 `echo`로 한 번에 쓰도록 고쳤다 (아래 명령).

## 실험

공통: `JOB_CHUNK_BYTES=64`, `JOB_CHUNK_DELAY_MS=200` → Job 하나 약 **2.65초**, W=2, P=4

```bash
# 동시 요청 (xargs -P: 최대 동시 개수)
seq 30 | xargs -P 30 -I{} sh -c 'r=$(curl -s -w "\t%{http_code}" -X POST localhost:3000/jobs -H "content-type: application/json" -d "{\"file\":\"sample.log\",\"contains\":\"ERROR\"}"); echo "$r"' | sed -E 's/.*"error":"([^"]+)".*\t/\1 /; s/.*"job_id".*\t/accepted /' | sort | uniq -c

# 일정 간격 (0.13초마다 하나)
for i in $(seq 100); do (r=$(curl -s -w "\t%{http_code}" -X POST localhost:3000/jobs -H "content-type: application/json" -d '{"file":"sample.log","contains":"ERROR"}'); echo "$r") & sleep 0.13; done | sed -E 's/.*"error":"([^"]+)".*\t/\1 /; s/.*"job_id".*\t/accepted /' | sort | uniq -c

# 시각 붙여 보기
docker compose logs -t --since 2m backend | grep -E "admitted|started job|SAVED"
```

| # | N | Q | C | 요청 | accepted | admission_busy | queue_full | 관찰 |
|---|---|---|---|---|---|---|---|---|
| 1 | 2 | 8 | 16 | 30 동시 | 10 | 10 | 6 (+4 섞인 줄) | 출력 섞임 문제 발견 |
| 2 | 2 | 8 | 16 | 30 동시 | 10 | 13 | 7 | 채널에 들어간 17 = C(16) + Manager가 꺼낸 1 |
| 3 | 2 | 8 | 64 | 30 동시 | 10 | **0** | 20 | C > 버스트면 전부 Manager까지 간다 |
| 4 | 2 | **46** | 64 | 30 동시 | **30** | 0 | 0 | queued 최대 28/46. 2개씩 15차례 |
| 5 | **20** | 46 | 64 | 30 동시 | 30 | 0 | 0 | 접수 30개 80ms, **전체 5.38초** (N=2이면 약 39초) |
| 6 | 20 | 46 | 64 | 100 (`-P 30`) | **66** | 0 | 34 | 두 번 모두 66 = N+Q |
| 7 | 20 | 46 | 64 | 100 (0.13초 간격) | **100** | 0 | 0 | queued 최대 **1** |
| 8 | 1000 | 200 | 100 | 500 (0.13초 간격) | 500 | 0 | 0 | running 계속 **19** |

**N+Q는 결정적, C는 타이밍에 따라 다르다**
- accepted는 1~3에서 모두 10(N+Q), 6에서 두 번 모두 66(N+Q). 버스트 동안 끝나는 Job이 없으면 수용량은 정확히 N+Q다.
- 접수 직후 `start_ready_jobs`가 바로 claim하므로 처음 N개는 queued에 머물지 않는다 (`queued 1/8`이 세 번 반복). 그래서 Q는 "대기만 하는 Job 수"이고, 수용량은 N+Q다.
- busy와 queue_full의 비율(1: 10/6+4, 2: 13/7)은 실행마다 다르다. 버스트가 도착하는 동안 Manager가 채널에서 몇 개를 꺼냈느냐에 달려 있다.

**C의 대가: 어디서, 얼마나 싸게 거절하나**

| | `admission_busy` (C가 작을 때) | `queue_full` (C가 클 때) |
|---|---|---|
| 거절 시점 | handler에서 즉시 | 채널에서 차례를 기다린 뒤 |
| DB 비용 | 없음 | 요청마다 `COUNT(*)` 1회 |
| Manager 시간 | 쓰지 않음 | 요청마다 1~7ms (그동안 Job 완료 처리·claim을 못 함) |

**Q의 대가: 거절 대신 대기**
- 실험 4에서 거절은 20 → 0이 됐지만 처리량(N=2, 초당 약 0.77개)은 그대로다. 마지막 Job은 약 14 × 2.6 ≈ 36초 기다렸다고 계산된다 (이 실행은 시각을 찍지 않아 계산값).
- Q를 늘리는 것은 "더 많이 처리"가 아니라 "잃지 않고 미루기"다.

**N이 처리량을 바꾼다 (실험 5)**

| 구간 | 시각 |
|---|---|
| 접수 30개 (80→109) | 07.210 → 07.290 (80ms, 접수 하나 약 1.4ms) |
| 1차 20개 | 시작 07.213~07.276 → SAVED 09.890~09.911 |
| 2차 10개 | 시작 09.906~09.925 → SAVED 12.572~12.586 |
| 전체 | 5.38초. 가장 오래 기다린 job-109: 2.6초 |

- **W=2로 Job 20개가 동시에 돌았다.** 이 Job은 대부분 `sleep`으로 기다리고, 기다리는 task는 thread를 차지하지 않는다 (4주차 남은 질문 "W와 N" 해결).
- **P=4는 병목이 아니었다.** 20개 저장이 21ms 안에 끝났다 (저장 하나 약 1ms).
- **빈자리는 즉시 채워진다.** 13번째 SAVED(09.905) 1ms 뒤 job-100 시작. tick(1초)이 아니라 `join_next` → 루프 맨 위 `start_ready_jobs`.

**도착 속도와 Little의 법칙 (실험 6~8)**
- 같은 100개라도 1초 안에 몰리면 34개 거절, 고르게 보내면 0개. 거절을 정하는 것은 총 요청 수가 아니라 **도착 속도와 처리 속도의 차이**다.
- **L = λ × W** (시스템 안 평균 개수 = 도착 속도 × 머무는 시간)
  - 실험 8: 실제 도착 간격 약 0.14초(`sleep 0.13` + 프로세스 생성) → λ ≈ 7.1/s, W ≈ 2.65초 → L ≈ 18.8. 로그의 **running 19**와 일치.
  - 실험 7: L ≈ 20 ≈ N이라 queued로 넘친 것이 최대 1.
- 평소 필요한 N은 λ × W가 정한다. 실험 8에서 N=1000 중 쓰인 자리는 19뿐이다.

## 스스로 답해 볼 질문 (완료 기준)

1. count와 insert 사이에 다른 요청이 끼어들어 Q를 넘길 수 있나? handler에서 세는 B안과 무엇이 다른가? (이 함수를 실행하는 task의 수)
2. Manager가 `admit`을 `.await`하는 동안 다른 `select!` 분기(tick, Job 완료, 다음 접수)는 어떻게 되나? 그래도 괜찮은 이유와, 괜찮지 않게 되는 조건은?
3. `try_reserve`로 permit을 먼저 얻는 것과 `try_send`의 차이는? permit을 얻은 뒤의 `permit.send`가 실패하지 않고 `.await`도 없는 이유는?
4. `reply_rx.await`의 두 겹 `Result`에서 각 `?`가 무엇을 반환하나?
5. `reply.send`가 실패하면 DB는 어떤 상태일 수 있나? 왜 되돌리지 않나? 클라이언트가 재시도하면 무엇이 생기나?
6. 202는 여전히 "commit 뒤에만"인가? 그 보장을 이제 누가 나눠 갖나?
7. `AdmitRequest`는 왜 `&str`을 빌리지 못하고 `String`을 소유해야 하나? `Manager::admit` 안의 `NewJob`은 왜 빌려도 되나?
8. 각 permit의 수명은 실제 작업과 일치하나? (채널 permit: reserve~send / oneshot `reply`: Manager가 답할 때까지 / 실행 자리: `JoinSet`에 spawn~join)
9. C를 크게 하면 무엇이 좋아지고 무엇을 잃나? N을 1000으로 하면 평소에는 왜 아무 차이가 없나?

## 남은 질문

- **P=1 비교:** 하지 않았다. N > P일 때 Job 저장, 접수(count/insert), API 조회가 같은 연결을 두고 경쟁하는 모습을 아직 보지 않았다.
- **N ≫ P의 버스트:** N=1000에 1000개가 몰리면 동시에 끝난 Job들이 연결 4개 앞에 줄을 서고, `acquire_timeout`(3초)에 걸리면 **분석은 끝났는데 저장이 실패**할 수 있다. fd 한도(EMFILE)도 함께 본다. N은 평소 부하가 아니라 최악의 순간에 뒤쪽 자원이 버티는 크기로 정한다.
- **Manager의 접수 상한:** 접수 하나 약 1.4ms를 한 task가 순서대로 처리하므로 초당 약 700건이 상한이다. worker thread를 늘려도 바뀌지 않는다. 확인 실험(W=2 vs 8, 1000개 버스트)은 하지 않았다.
- **거절마다 `COUNT(*)`:** queued 수를 Manager 메모리에 들면 DB 왕복이 없어지지만, 진실의 원천(DB)과 어긋날 수 있다 → 9주차 복구와 함께.
- **재시도 안내와 멱등성:** 503에 `Retry-After`가 없다. `requester gone`이나 "commit됐는데 응답 유실"에서 재시도하면 같은 Job이 둘 생긴다 → idempotency key (8주차 이후).
- **Manager가 죽으면:** 모든 접수가 `manager_unavailable`이 된다. 감시와 복구는 10주차 종료 처리와 함께.
- **서버가 여러 대면:** Q를 Manager 한 곳에서 센다는 전제가 깨진다 (첫 완성본은 단일 인스턴스).

## 다음 주 목표

6주차: 실행 중 진행량을 일정 간격으로 checkpoint하고, 대기 중(`queued`)인 Job을 취소하는 `POST /jobs/{id}/cancel`을 만든다.
