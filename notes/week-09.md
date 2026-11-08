# 9주차 기록: 재시작 복구

- 기간: 2026-11-08
- 커밋: `e38607c`(8주차) 다음에 9주차 구현. 이 기록과 함께 커밋한다.
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 9주차

## 큰 그림: 이번 주에 고친 문제

```
프로세스가 죽는다 (SIGKILL, 컨테이너 재생성, cargo watch 재시작 …)
  → 메모리에 있던 것: Job task, CancellationToken, 계산 중이던 결과 → 사라진다
  → DB에 있던 것: jobs 행 → 남는다
       queued        → 문제없다. 새 프로세스가 claim해서 처음부터 실행한다 (3주차 약속)
       running 등    → 문제다. 이 행을 바꿀 task가 더는 없다 → "영원히 running"
```

DB에는 Job이 "실행 중"이라고 적혀 있다. 하지만 실제로 그 Job을 실행하는 task는 어디에도 없다.
9주차 복구는 이렇게 **기록과 실제가 어긋난 상태를 시작할 때 한 번 맞추는 일**이다.

## 규칙 (계획서 §4)

| 시작 시점 DB 상태 | 복구 | 이유 |
|---|---|---|
| `running`·`cancelling` | `failed` + `process_interrupted`, version+1 | 주인(Job task)이 없다 |
| `queued` + `cancel_requested` | `cancelled`, version+1 | 취소 의도가 저장돼 있다 (방어 규칙) |
| `queued` | 그대로 둔다. Manager가 평소처럼 claim한다 | 처음부터 다시 실행 (오프셋 재개 없음) |
| 입력 파일 없음 | 복구에서 보지 않는다. claim 뒤 `failed(input_missing)` | 4주차 실행 경로가 이미 처리한다 |
| 최종 상태 | 건드리지 않는다 | 완료 이력 보존 |

설계에서 정한 것 세 가지:
1. **owner_id로 거르지 않는다.** 단일 인스턴스라는 전제에서는 "복구 전에 있는 running은 모두 주인이 없다". 근거는 실험 0에 있다.
2. **복구가 claim보다 먼저다.** 복구가 성공할 때까지 claim하지 않는다. 실패하면 다음 반복에서 다시 시도한다. 접수는 계속 받는다.
3. **한 transaction 안에서 `FOR UPDATE`로 처리한다.** 로그에 남기는 id 목록이 실제로 바꾼 행과 같아진다. 멱등이라 결과를 모른 채 실패해도 다시 하면 된다.

## 흐름

```
프로세스 시작 → Manager::run
  loop {
    if !recovered → recover()                                    9주차-2
        timeout(1s, repository::recover_on_startup(now))         9주차-1
          BEGIN
          ① SELECT id … running·cancelling FOR UPDATE → UPDATE → failed(process_interrupted), v+1
          ② SELECT id … queued + cancel_requested FOR UPDATE → UPDATE → cancelled, v+1
          ③ SELECT COUNT(*) … queued
          COMMIT
        Ok(Ok)  → recovered = true, warn(interrupted id) + info("recovery done")
        Ok(Err) → warn "recovery failed, retry before claiming"
        Err     → warn "recovery timed out, retry before claiming"
    if recovered → start_ready_jobs()      ← 복구 전에는 여기까지 오지 않는다
    select! { 명령 | tick | 완료 }          (그대로)
  }
```

## 이번 주 구현

| 위치 | 하는 일 |
|---|---|
| `repository::RecoveryReport` | `interrupted: Vec<JobId>`, `cancelled: Vec<JobId>`, `queued: u64` |
| `repository::recover_on_startup` (9주차-1) | 위 흐름의 ①②③을 한 transaction 안에서 실행. 진행 컬럼(bytes_read 등)은 건드리지 않는다 |
| `Manager.recovered` + `run()` 순서 | 복구가 성공해야 claim한다 (Claude가 준비) |
| `Manager::recover` (9주차-2) | timeout, 결과 세 갈래, `recovery done` 로그를 늘 남긴다 |

## 구현하며 막힌 곳

- **`tx.commit()`이 빠졌다.**
  - sqlx의 `Transaction`은 commit 없이 drop되면 **rollback**된다.
  - 그래서 로그에는 "964, 972, 973 정리함"이 찍히는데 DB는 그대로다. 다음 재시작에서도 같은 id가 다시 나와서 "멱등이라 그렇구나" 하고 넘어가기 쉽다.
  - 리뷰에서 발견하고 반환 직전에 `tx.commit().await?`를 넣었다.
- **②의 UPDATE가 빠졌다.**
  - SELECT만 해서 보고서에는 cancelled로 나오지만, 행은 queued로 남아 실행된다.
  - 지금 코드에서는 이 상태가 생기지 않아서 실험으로는 드러나지 않는다. 그래서 더 놓치기 쉽다.
- **`.map(JobId)` 빌드 오류 E0277.**
  - `Vec<JobId>`를 만들지 못하고 "`fn(u64) -> JobId`의 iterator"가 됐다. 클로저 안에서 생성자를 호출하지 않고 함수 자체를 값으로 돌려준 모양이다.
  - `.map(JobId)`는 생성자를 함수로 넘기는 것이고, `.map(|id| JobId)`는 함수를 값으로 반환하는 것이다. 둘은 다르다.
- **정리할 게 없으면 로그가 하나도 안 남았다.**
  - "복구 성공, 할 일 없음"과 "복구가 아직 안 돌았음"을 구별할 수 없었다.
  - 그래서 `recovery done interrupted=… cancelled=… queued=…`를 늘 찍는다. 실험 2에서 "언제 복구가 성공했나"를 이 줄로 확인했다.

## 실험

### 실험 0: 구현 전. 실행 중에 강제 종료(SIGKILL)

Job 3개를 넣는다(N=2라서 2개는 실행, 1개는 대기). 3초 뒤 `pkill -KILL`, `touch`로 cargo watch를 재시작한다.

| id | 결과 | version | bytes | owner_id |
|---|---|---|---|---|
| 972 | **running (영원히)** | 1 | 300 | 1cfa0d6f03d2 |
| 973 | **running (영원히)** | 1 | 300 | 1cfa0d6f03d2 |
| 974 | succeeded (재시작 뒤 처음부터 실행) | 2 | 824 | 1cfa0d6f03d2 |
| (964) | running, 하루째 | 1 | 200 | b3dc9cbe7212 |

- 972와 973은 마지막 checkpoint(18:10:08.930) 뒤로 아무도 바꾸지 않는다.
- **새 프로세스의 owner_id도 `1cfa0d6f03d2`다.** 같은 컨테이너라 HOSTNAME이 같다. owner_id로는 "죽은 실행"과 "살아 있는 실행"을 구별할 수 없다.
- 새 Manager는 메모리 기준으로 "실행 중 0개"로 시작해 974를 바로 claim했다. DB 기준으로는 running이 3개인데 실제로 실행 중인 것은 하나도 없었다.

### 실험 1: 구현 뒤. 같은 방법

먼저 9주차-2를 저장하자 cargo watch가 재시작했다. 그때 964, 972, 973이 정리됐다(20:21:31, 시작 20ms 뒤). 셋 다 `failed / process_interrupted`, version 2, 진행량은 그대로였다.

같은 방법으로 다시 했을 때:
```
20:54:24.10  job-975, 976 started / 977 queued
      SIGKILL → 재시작
20:54:30.407 manager started
20:54:30.415 WARN interrupted=["job-975","job-976"]
20:54:30.415 INFO recovery done interrupted=2 cancelled=0 queued=1
20:54:30.421 job-977 started            ← 복구 6ms 뒤 claim
20:54:38.995 job-977 succeeded 824B
```
- 975와 976은 `failed / process_interrupted`, v2, 300B. 재시작한 지 **8ms** 만에 확정됐다.
- claim은 복구 **다음에** 일어났다. 순서가 반대였다면 977도 running 상태에서 함께 failed가 됐을 것이다.
- 정리할 게 없던 재시작 5번에서도 `recovery done interrupted=0`이 찍혔다.

### 실험 2: DB를 멈춘 채 재시작

Job 2개를 넣고 `docker compose stop mysql`, 강제 종료, 재시작, 37초 뒤 `docker compose start mysql` 순서로 진행했다.

```
21:02:09     job-978, 979 started
21:02:13     DB stop → checkpoint 실패 (EOF → timeout 500ms → DNS 실패)
21:02:18.8   두 Job 분석 완료 (824B, 일치 3줄) → final save 재시도 200ms…2s
21:02:27.886 ERROR final save gave up, result lost, left running   ← 8주차 예산 10s
21:02:39     SIGKILL → 재시작
21:02:39.692 recovery failed (DNS)
21:02:39.696 recovery failed (DNS)      ← 4ms 뒤 (interval의 첫 tick은 바로 완료)
 … 1초마다 recovery failed (총 39번), job started 없음
21:03:16.742 복구 시도 시작 (= finished_at)
21:03:17.22  mysqld ready for connections
21:03:17.411 interrupted=["job-978","job-979"], recovery done
```
- **DB가 없는 동안 claim이 한 번도 없었다.** 복구가 claim을 막는 문 역할을 했다.
- 시도 하나는 약 6ms 만에 실패했다. 이름 조회(DNS)에서 바로 실패하므로 1초 timeout까지 가지 않는다. 1초 간격은 backoff가 아니라 poll tick이다.
- 마지막 시도는 DB가 뜨기 전에 시작해서, 연결을 기다리다 669ms 뒤에 성공했다. `finished_at`은 시도를 시작한 시각이다(8주차 규칙).
- **결과를 계산했는데 failed로 남았다.**
  - 978과 979는 분석을 끝냈지만 결과를 DB에 저장하지 못했다. DB에는 마지막 checkpoint인 300B, running만 남았다.
  - 복구는 끝까지 계산됐다는 사실을 알 길이 없으니 `process_interrupted`로 정리한다. 저장되지 않은 결과는 없는 결과이므로 이것이 맞다.
  - 이렇게 8주차의 "left running"을 9주차 복구가 받는다.
- 기록에 남은 진행량은 "실제 진행"이 아니라 "마지막으로 저장된 진행"이다. 메모리에서는 824B까지 갔지만 DB에는 300B다.

## 질문과 답

질문마다 답의 근거가 된 실험을 함께 적었다.

**1. 왜 owner_id로 거르지 않나?**
owner_id는 "누가 실행했나"의 기록이다. 그 실행이 아직 살아 있는지는 알려 주지 않는다.
실험 0에서 죽은 972/973과 새 프로세스의 owner_id가 둘 다 `1cfa0d6f03d2`였다.
- `owner = 내 것`으로 거르면: 살아 있다고 착각한다.
- `owner ≠ 내 것`으로 거르면: 964만 정리되고 972/973은 남는다.

단일 인스턴스에서 복구는 claim보다 먼저 돈다. 그 순간 DB의 running은 모두 이전 프로세스가 남긴 것이다.

**2. 왜 복구가 claim보다 먼저인가?**
복구는 "지금 running인 것은 모두 주인이 없다"는 전제로 동작한다.
claim이 먼저 돌면 방금 내가 claim한 Job도 running이 되고, 복구가 그것까지 failed로 만든다.
실험 1에서 `recovery done`(.415) 다음에 `job started 977`(.421)이 찍힌 것이 이 순서다.

**3. 왜 한 transaction에 `FOR UPDATE`인가?**
두 가지 이유가 있다.
- **전부 아니면 전무:** ①만 반영되고 ②가 빠지는 중간 상태가 없다. commit이 빠졌을 때는 반대로 전부 rollback됐다(막힌 곳 1).
- **같은 행을 본다:** MySQL에서 그냥 SELECT는 transaction 시작 시점의 스냅샷을 읽는다. UPDATE는 최신 행을 읽는다. 그래서 둘이 다른 행을 볼 수 있다. `FOR UPDATE`를 쓰면 SELECT도 최신 행을 읽고 그 행을 잠근다. 그 결과 "로그에 남긴 id = 실제로 바꾼 행"이 된다.

복구하는 동안 누군가 그 Job에 `POST /cancel`을 보내면, 그 요청은 잠금이 풀릴 때까지 기다린다. 풀린 뒤에는 `failed`를 보게 되어 409를 받는다.

**4. version은 왜 올리나?**
전제("이전 프로세스는 죽었다")가 틀렸을 때를 대비한 안전장치다.
옛 task가 어딘가 살아 있다가 `finish_succeeded(… WHERE version = 1)`을 보낸다고 하자. version이 이미 2이므로 0행이 바뀌고 `Ok(false)`가 돌아온다. 그래서 복구가 정한 `failed`를 덮어쓰지 못한다.
이것은 6~8주차의 fencing과 같은 장치다. 이번 실험에서는 전제가 지켜져서 이 경우가 나오지 않았다.

**5. commit 결과를 모른 채 실패해도 다시 실행해도 되나?**
된다. 경우는 둘이다.
- 실제로 반영됐다면: 다음 실행에서 running이 0개라 `interrupted=0`으로 끝난다. 964/972/973을 정리한 뒤의 재시작 5번이 그랬다.
- 반영되지 않았다면: 같은 행을 다시 정리한다.

어느 쪽이든 결과가 같다(멱등). 그래서 8주차의 `commit_unknown`처럼 따로 처리할 필요가 없다. 실험 2에서 39번 실패한 동안에도 DB는 바뀌지 않았고, 40번째에 한 번 정리됐다.

**6. cancelling이었던 Job은 왜 cancelled가 아니라 failed인가?**
`cancelled`는 "멈춘 것을 확인했다"는 뜻이다. 그것을 확인하는 것은 Job task다(7주차의 `finish_stopped`).
그 task가 없으니 멈췄는지, 끝까지 갔는지, 결과가 있었는지 알 수 없다.
실험 2의 978/979처럼 실제로는 끝까지 계산했을 수도 있다. 그래서 "중단됨"으로만 적는다.

**7. queued + cancel_requested는 지금 생기지도 않는데 왜 규칙을 두나?**
6주차 `request_cancel`은 queued를 바로 cancelled로 바꾸므로, 지금은 이 상태가 생기지 않는다.
하지만 나중에 코드가 바뀌어(10주차 종료 처리 등) 이 상태가 생기면, 사용자가 취소한 Job이 재시작 뒤 실행돼 버린다.
비용이 쿼리 두 개뿐이라 미리 막아 둔다.

**8. 입력 파일이 사라진 queued는 왜 복구에서 보지 않나?**
claim 뒤의 `resolve_input_path`가 이미 `failed(input_missing)`으로 처리한다(4주차 실험 C).
복구에서 확인해도 복구와 claim 사이에 파일이 또 사라질 수 있다. 그러니 어차피 실행 직전에 다시 확인해야 한다. 같은 확인을 두 곳에 둘 이유가 없다.

## 남은 질문

- **실패 로그가 너무 많다:** DB가 37초 없는 동안 warn이 39번 찍혔다. 처음 한 번만 warn을 남기고 이후는 N번마다 또는 debug로 남길지, backoff를 둘지 정해야 한다. 8주차 claim backoff와 같은 항목이다.
- **결과 유실과 중단을 구분하지 못한다:** 978/979는 계산을 끝냈지만 `process_interrupted`로 남았다. 구분하려면 결과를 DB가 아닌 다른 곳(파일 등)에 먼저 남겨야 한다. 이번 범위 밖이다.
- **복구 전의 `/ready`:** 복구가 끝나지 않으면 접수는 받지만 실행하지 않는다. ready는 지금 "DB에 닿는가"만 본다. 복구 완료도 반영할지 정해야 한다.
- **단일 인스턴스 전제:** 인스턴스가 둘이 되면 "복구 전의 running은 모두 주인 없음"이 깨진다. 다른 인스턴스가 실행 중인 Job까지 failed로 만든다. 그때는 lease(주기적으로 갱신하는 heartbeat와 만료 시각)가 필요하다. 이번 범위 밖이다.

## 다음 주 목표

10주차: 정상 종료.
- SIGTERM을 받으면 접수를 막는다.
- 실행 중인 Job은 유예 시간 동안 기다리고, 그 뒤 취소한다.
- 이번 주는 "갑자기 죽었을 때 뒤처리"였다. 다음 주는 **죽기 전에 스스로 정리**해서 `process_interrupted`가 덜 생기게 한다.
