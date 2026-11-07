# async-job-lab

Rust · Tokio · Axum으로 만드는 **비동기 로그 분석 서비스**이자, Docker Compose 기반 12주 학습 프로젝트입니다.
사용자가 로그 파일 분석을 요청(Job)하면 서비스가 작업을 접수·실행·취소하고, 상태와 결과를 MySQL에 저장합니다.

요청 · Future · Tokio task · OS thread · DB 상태의 수명을 하나의 동작하는 서비스 안에서 연결해 이해하는 것이 목적입니다.
전체 설계는 [`docs/Rust_Tokio_Axum_Project_Plan.docx`](docs/Rust_Tokio_Axum_Project_Plan.docx) (계획 버전 2.1)에 있습니다.
진행 순서와 단계별 할 일은 [`PLAN.md`](PLAN.md)(전체 일정·인프라)와 [`backend/PLAN.md`](backend/PLAN.md)(코드 단계별 입력·기능·출력)에 정리되어 있습니다.

## 현재 상태

1주차 진행 중입니다. 아래 표는 **계획이 아니라 실제 구현 여부**입니다.

| 항목 | 상태 |
|---|---|
| Docker Compose (backend + MySQL 8.4, healthcheck) | 완료 |
| Axum 서버 (`multi_thread`, worker 2개) | 완료 |
| `GET /health`, `GET /ready` (DB 확인 + 200ms 타임아웃) | 완료 |
| DB 없이도 시작 (`connect_lazy`, `acquire_timeout` 3초) — MySQL 정지 시 `/ready`만 503 | 완료 |
| `GET /debug/slow` (풀 포화 재현용 실험 엔드포인트) | 완료 |
| `Probe<F>` — poll 횟수·시간·스레드를 기록하는 Future wrapper | 완료 |
| SQLx migration (`jobs` 테이블), compose `migrate` 서비스 | 완료 |
| MySQL 데이터 영속화 (`./mysql-data` bind mount) | 완료 |
| `LineAnalyzer` — 청크 단위 UTF-8 행 분석 (I/O 없는 순수 로직, 테스트 17개) | 완료 |
| `POST /jobs`, 조회, 취소, 파일 I/O 연결, Job Manager | 예정 |

## 빠른 시작

호스트에 Rust나 MySQL을 설치할 필요 없이 Docker만 있으면 됩니다.

```bash
cp .env.example .env
```

```bash
docker compose up
```

- 저장소 루트(`compose.yaml`이 있는 곳)에서 실행합니다. `.env`가 없으면 compose가 시작 전에 실패합니다.
- 시작 순서는 `mysql`(healthy) → `migrate`(`backend/migrations` 적용 후 exit 0) → `backend`입니다. migration이 실패하면 backend는 시작하지 않습니다.
- 새 migration을 추가한 뒤에는 `docker compose run --rm migrate`로 다시 적용합니다. 이미 적용된 migration 파일은 수정하지 않습니다.
- MySQL 데이터는 `./mysql-data/`에 남으므로 `docker compose down` 후에도 유지됩니다. 초기화하려면 스택을 내린 뒤 이 디렉터리를 지웁니다.
- backend 컨테이너는 `cargo watch --poll -x run`으로 동작하므로 `backend/src`를 저장하면 자동으로 다시 빌드·재시작합니다.
- 첫 실행은 `cargo-watch` 설치와 crate 다운로드로 몇 분 걸립니다.
- 컨테이너를 지우지 않는 한 설치는 유지됩니다 (`docker compose down` 후 `up`은 다시 설치).

```bash
curl -i http://localhost:3000/health   # 200: HTTP 생존 (DB 무관)
curl -i http://localhost:3000/ready    # 200: DB 연결 가능, 아니면 503
curl -i http://localhost:3000/debug/slow  # DB 커넥션을 10초간 점유 (실험용)
```

### 실험 예: 풀 포화

DB pool이 `max_connections(1)`로 설정돼 있습니다.
`/debug/slow`가 커넥션을 잡고 있는 동안 `/ready`를 호출하면 acquire에서 기다리다가 200ms 뒤 503이 되고, `/health`는 계속 200입니다.
`/debug/slow`를 연달아 두 번 호출하면 두 번째 요청은 `acquire_timeout`(3초) 뒤 503으로 거절됩니다.
"스레드가 막힌 것"과 "자원을 기다리는 것"의 차이를 `Probe` 로그로 확인할 수 있습니다.

## 설정

| 환경 변수 | 용도 | 기본값(compose) |
|---|---|---|
| `MYSQL_ROOT_PASSWORD`, `MYSQL_DATABASE`, `MYSQL_USER`, `MYSQL_PASSWORD` | `.env`에 두고 compose가 치환 | `.env.example` 참고 |
| `DATABASE_URL` | MySQL 접속 (compose가 위 값으로 조합해 migrate·backend에 전달) | `mysql://lab_db:lab_db@mysql:3306/async_job_lab` |

서비스 간 DB 주소는 `localhost`가 아니라 `mysql:3306`입니다. 포트 `3000`은 호스트의 `127.0.0.1`에만 공개됩니다.
`.env.example`의 DB 비밀번호는 로컬 학습용 값이므로 실제 환경에 사용하지 마세요.
`MYSQL_*` 값은 `mysql-data/`가 비어 있는 첫 시작 때만 계정 생성에 쓰입니다. 나중에 바꾸려면 `mysql-data/`를 지우고 다시 시작해야 합니다.

## 구조

```
async-job-lab/
├── backend/        # Rust package (Cargo.toml, src/, migrations/, fixtures/ 샘플 로그, scripts/ 재현 명령)
├── docs/           # 전체 설계 문서 (Word)
├── notes/          # 주간 기록 (week-NN.md)
├── compose.yaml    # backend + mysql
└── (예정) frontend/ infra/
```

## 목표 설계 (요약)

아래는 계획입니다. 아직 구현되지 않았습니다.

**API**

| API | 목적 | 응답 |
|---|---|---|
| `GET /health`, `GET /ready` | 생존 / DB 준비 | 200 / 준비 실패 503 |
| `POST /jobs` | 분석 작업 접수 | 202 / 400 / 503 |
| `GET /jobs/{id}` | 상태와 결과 조회 | 200 / 404 |
| `POST /jobs/{id}/cancel` | 취소 요청 | 202 / 404 / 409 |

**핵심 규칙**
- `202`는 Queued 레코드가 MySQL에 **commit된 뒤**에만 반환합니다. 메모리 채널 전달만으로 성공을 응답하지 않습니다.
- MySQL이 영속 상태의 기준이고, 메모리 대기열은 실행용 캐시입니다.
- 실행 수 N, 대기 수 Q, DB pool P, worker 수 W는 각각 별도 설정입니다.
- 취소 요청 ≠ 실제 종료. 종료를 확인한 뒤에 `Cancelled` / `TimedOut`을 확정하고, 최종 상태는 한 번만 확정합니다.
- 재시작 시 `Queued`는 복구하고, 이전 `Running`은 `Failed(process_interrupted)`로 기록합니다.
- 첫 완성본은 단일 backend 인스턴스입니다. 다중 replica의 claim/lease는 후속 범위입니다.
- 분석은 UTF-8 로그를 청크로 읽어 전체 행 수와 문자열 포함 행 수를 집계하며, 파일 전체를 메모리에 올리지 않습니다.

## 12주 일정

| 주차 | 내용 |
|---|---|
| 1 | Compose, MySQL, Axum, `/health`·`/ready`, SQLx pool, 첫 migration |
| 2 | 청크 단위 UTF-8 파일 분석, worker thread 관찰 |
| 3 | `POST /jobs` DB commit + 202, 조회, 재시작 후 유지 |
| 4 | Job Manager, Job task 분리, Running 전이 |
| 5 | N/Q/P 한도 분리, 포화 시 거절 |
| 6 | 진행량 checkpoint, 대기 Job 취소 |
| 7 | 실행 중 협력적 취소, timeout |
| 8 | DB 장애·pool 소진·결과 불명확 상태 |
| 9 | 강제 종료 후 복구 |
| 10 | SIGTERM, graceful shutdown |
| 11 | 멀티스테이지 이미지, non-root, ARM64 검증 |
| 12 | 자원 한도 실험, 통합 시나리오, README 완성 |

선택 확장: React 화면(2~3주), Kubernetes 배포(2~4주), idempotency key, SSE, 다중 replica claim.

## 기술 스택

Rust (edition 2024) · Tokio 1.48 · Axum 0.8.6 · SQLx 0.8.6 (MySQL) · MySQL 8.4 · Docker Compose

## 참고

- [Axum](https://docs.rs/axum/latest/axum/) · [Tokio graceful shutdown](https://tokio.rs/tokio/topics/shutdown) · [Tokio runtime](https://docs.rs/tokio/latest/tokio/runtime/) · [SQLx MySQL](https://docs.rs/sqlx/latest/sqlx/mysql/)
- 나머지 참고 자료는 설계 문서의 마지막 장에 있습니다.
