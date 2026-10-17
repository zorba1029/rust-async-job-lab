# 1주차 기록 — 인프라와 DB 기반

- 기간: 2026-10-09 ~ 10-11
- 커밋: `17d5f8d` (초기: Compose, Axum, `/health`·`/ready`·`/debug/slow`, `Probe`) → `b1dfd38` (README) → `5f8ed87` (migration) → `7eb8c2c` (모듈 분리) → `ac31766` (`connect_lazy`, `acquire_timeout`)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 1주차

## 이번 주 구현

| 항목 | 내용 |
|---|---|
| Compose | mysql(healthy) → migrate(exit 0) → backend 순서. 계정은 `.env`, DB는 `./mysql-data`에 영속화 |
| migration | `backend/migrations/0001_create_jobs.sql`(`jobs` 테이블), `src/bin/migrate.rs`(`sqlx::migrate!()`), 재빌드용 `build.rs` |
| HTTP | `/health`(DB 무관), `/ready`(acquire + `SELECT 1`, 전체 200ms `select!`), `/debug/slow`(연결 10초 점유) |
| `Probe<F>` | poll 횟수, 첫 poll 이후 시간, poll 한 번의 시간, thread ID를 출력하는 Future wrapper |
| pool | `connect_lazy` + `acquire_timeout(3s)` + `max_connections(1)` |
| 모듈 | `main.rs` / `api.rs` / `probe.rs` |

## 확인한 동작과 근거

**DB 없이 시작하기**
- 예상: MySQL이 멈춘 상태에서 backend를 다시 시작해도 `/health`는 응답한다.
- 실제(변경 전): `connect()`가 시작 시점에 연결을 맺다가 실패 → `main`이 `?`로 종료 → `bind`까지 가지 못해 `/health`도 무응답.
- `docker compose up backend`로는 재현되지 않았다. `depends_on`이 mysql을 먼저 띄우기 때문. `up --no-deps backend`로 재현.
- 수정: `connect_lazy` → `/health` 200, `/ready` 503. `docker compose start mysql` 후 backend 재시작 없이 `/ready` 200으로 복구.

**`acquire_timeout` (pool 크기 1, `/debug/slow` 두 번 연속)**

| 설정 | 두 번째 요청 |
|---|---|
| 30초(기본) | 200, 18.87초 (약 8.9초 연결 대기 + 10초 쿼리) |
| 3초 | 503, 3.00초 |
| `max_connections(2)` | 둘 다 200, 약 10초 (두 번째 연결을 새로 맺음) |

**Probe 로그**
- 8,869ms를 기다린 `db.acquire`가 poll은 2번뿐: 기다리는 동안 worker를 쓰지 않는다.
- 같은 `Pending → Ready`라도 깨운 주체가 다르다.

  | 깨운 주체 | 근거 로그 |
  |---|---|
  | sqlx pool (연결 반환) | 30초 설정의 두 번째 `db.acquire` (8,869ms) |
  | Tokio I/O driver (epoll, 소켓) | `db.query`, 첫 연결 handshake |
  | Tokio time driver (timeout) | 3초 설정의 두 번째 `db.acquire` (3,001ms에 Ready, 값은 `Err(PoolTimedOut)`) |

- lazy pool의 첫 `acquire`는 poll 6~7번, 20~30ms(handshake). 그중 poll 한 번이 11~15ms 동안 CPU 사용(TLS·인증 계산으로 추정).
- `multi_thread`에서 같은 Future가 thread 2와 3을 오가며 poll된다.

**migration**
- 두 번째 실행은 `already applied`. `_sqlx_migrations`에 version과 checksum이 남는다.
- `./mysql-data` bind mount: `down` → `up` 후에도 데이터 유지. macOS 파일시스템 때문에 MySQL이 `lower_case_table_names=2`로 자동 전환.

## 수명과 소유권

- **`Rc`와 `Send`:** `Rc`가 `.await`를 넘어 살아 있으면 handler Future 전체가 `!Send`가 되어 axum이 거절한다. await 전에 `Rc::unwrap_or_clone`으로 `String`으로 바꿔 해결.
- **pool 연결:** `pool.acquire()`로 얻은 연결은 drop될 때 pool로 돌아간다. `migrate.rs`에서 연결을 쥔 채 `MIGRATOR.run(&pool)`을 부르면, pool 크기가 1이라 `run`의 acquire가 timeout까지 기다린다. 블록으로 수명을 끝내 먼저 반환.
- **`select!`와 drop:** `/ready`의 200ms 분기가 이기면 `check_db` Future는 끝까지 poll되지 않고 drop된다.
- **`connect_lazy`:** URL만 검사하고(그래서 async가 아님) 실제 연결은 첫 `acquire()`에서 맺는다. 설정 오류(URL)는 시작 시 실패, 실행 중 상태(DB 다운)는 요청마다 판단.

## 남은 질문

- `/ready`가 200ms 제한에 걸려 503일 때, `ready.acquire` Probe 로그가 Pending만 남는지(Future가 drop됨), 아니면 오류로 Ready가 찍히는지(acquire가 먼저 실패) 아직 로그로 확인하지 않았다.
- `Probe`는 Ready의 값(Ok/Err)을 보여 주지 않는다. timeout으로 끝난 acquire와 성공한 acquire를 로그로 구분하려면?
- 앱 계정(DML)과 migration 계정(DDL) 분리 → 11주차로 미룸.
- `lower_case_table_names=2`가 Linux 배포(값 0)와 다른 문제 → 11주차.

## 다음 주 목표

청크 단위 UTF-8 로그 분석. 파일 전체를 메모리에 올리지 않고 분석하며, 분석 중에도 다른 HTTP 요청에 응답하는지 관찰한다.
