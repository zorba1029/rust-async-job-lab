# async-job-lab 전체 계획

`docs/Rust_Tokio_Axum_Project_Plan.docx`(계획 버전 2.1)를 **실행 순서** 중심으로 다시 정리한 문서입니다.
이 문서는 전체 일정, 핵심 규칙, 작업 방식, 인프라·배포를 다룹니다.
**Rust 코드의 단계별 입력·기능·출력은 [`backend/PLAN.md`](backend/PLAN.md)** 에 있습니다.

- 표시: ✅ 완료 · 🔶 진행 중 · ⬜ 예정 · ⏸ 보류
- 진행 상황 기준일: 2026-11-17 (12주 완료). 날짜는 계획서의 주말 일정이며 실제 진행에 맞춰 조정합니다.

---

## 1. 한 문단 요약

사용자가 로그 파일 분석을 요청(Job)하면 서버가 **MySQL에 먼저 기록(commit)한 뒤 202로 접수**하고, 별도 task에서 파일을 청크 단위로 읽어 집계합니다. 여기에 취소, timeout, DB 장애, 재시작, 종료를 하나씩 추가하면서 **요청 · Future · Tokio task · OS thread · DB 상태의 수명이 어떻게 연결되는지**를 직접 관찰하는 것이 목적입니다.

## 2. 12주 일정

| 주차 | 날짜 | 주제 | 핵심 산출물 | 상태 |
|---|---|---|---|---|
| 1 | 10/9~10 | 인프라·DB 기반 | Compose, MySQL, `/health`·`/ready`, migration | ✅ |
| 2 | 10/16~17 | 청크 단위 파일 분석 | `LineAnalyzer`, 파일 읽기, thread 관찰 (`/debug/*`) | ✅ |
| 3 | 10/23~24 | 접수·조회 API | `POST /jobs` (commit 후 202), `GET /jobs/{id}`, KST 저장 | ✅ |
| 4 | 10/30~31 | 실행 엔진 | Job Manager, Job task, Queued→Running→Succeeded, `job_results`, panic 수집 | ✅ |
| | | **중간 점검** | 접수 → 실행 → 조회 경로 확보 | |
| 5 | 11/6~7 | 한도 | 실행 N · 대기 Q · pool P 분리, 포화 시 503 | ✅ |
| 6 | 11/13~14 | 진행량·대기 취소 | checkpoint, `POST /jobs/{id}/cancel` | ✅ |
| 7 | 11/20~21 | 실행 중 취소·timeout | `CancellationToken`, cancelled/timed_out | ✅ |
| 8 | 11/27~28 | DB 장애 | DB timeout, 최종 저장 재시도, 결과 불명확(`commit_unknown`) | ✅ |
| | | **중간 검증** | API · 실행 · DB 기록 · 취소 연결 | |
| 9 | 12/4~5 | 재시작 복구 | Queued 재적재, 이전 Running → Failed | ✅ |
| 10 | 12/11~12 | 정상 종료 | SIGTERM, 접수 차단, 유예 후 취소 | ✅ |
| 11 | 12/18~19 | 이미지·배포 준비 | 멀티스테이지, non-root, ARM64 | ✅ |
| 12 | 12/25~26 | 통합 검증·문서 | 자원 한도 실험, 통합 시나리오, README | ✅ |

**12주 완료 (2026-11-17).** 다음은 새 프로젝트: 사용자 흐름부터 시작하는 실용 서비스(동시 예약 경쟁, 웹 화면 → backend → DB, 필요하면 Redis·Kafka). 이 lab의 회고는 [`notes/week-12.md`](notes/week-12.md) · 재현: `backend/scripts/run-all.sh`

---

## 3. 지켜야 할 핵심 규칙

모든 단계에 적용됩니다. 구현이 이 규칙과 어긋나면 규칙 쪽을 기준으로 삼습니다.

| 규칙 | 의미 |
|---|---|
| **202는 DB commit 뒤에만** | 메모리 채널에 넣었다는 것만으로 성공을 응답하지 않습니다. |
| **MySQL이 영속 상태의 기준** | 메모리 대기열은 실행용 캐시입니다. `status='queued'`인 행들이 곧 영속 대기열입니다. |
| **W · N · Q · P는 각각 별도 설정** | worker thread 수, 실행 Job 수, 대기 Job 수, DB pool 크기. 하나를 늘린다고 다른 것이 늘지 않습니다. |
| **취소 요청 ≠ 실제 종료** | 종료를 확인한 뒤에 `cancelled`/`timed_out`을 확정합니다. |
| **최종 상태는 한 번만 확정** | `version` 조건부 UPDATE로 경합을 DB가 판정합니다. |
| **transaction은 짧게** | 파일 분석이나 큐 대기를 transaction 안에 넣지 않습니다. |
| **로그 원문은 DB·로그에 넣지 않음** | DB에는 `input_key`(경로)만, 오류에는 기계용 코드만 저장합니다. |
| **첫 완성본은 단일 backend 인스턴스** | 다중 replica의 claim/lease는 후속 범위입니다. |
| **시각은 KST로 저장** | 현재 시각은 `clock::now_kst()`만 쓰고, DB와는 시간대 없는 KST 값으로 주고받습니다. sqlx 세션과 MySQL 서버도 `+09:00`. (3주차 결정, [`backend/PLAN.md`](backend/PLAN.md) 3주차) |

## 4. 작업 방식

| 항목 | 방식 |
|---|---|
| 역할 분담 | 준비 작업과 인프라(모듈 분리, SQL, compose 연결)는 Claude가 하고, **핵심 Rust 로직은 직접 구현**합니다. Claude가 뼈대·테스트·TODO를 만들고, 구현 뒤 리뷰합니다. |
| Docker | 컨테이너 시작·정지(`up/down/stop/start/run`)는 **직접 실행**합니다. Claude는 명령과 관찰 포인트만 드립니다. |
| git push | 직접 합니다. |
| 테스트 | backend가 떠 있으면 `docker compose exec backend cargo test`, 없으면 `docker compose run --rm --no-deps backend cargo test` |
| 주간 기록 | `notes/week-NN.md`. 커밋, 구현 기능, 예상 동작, 실제 로그, 수정 이유, 남은 질문, 다음 목표 (`docs/`에는 Word 계획서만 둠) |

---

## 5. 인프라와 배포 단계

### 개발 환경 (1주차) ✅

| 구성 요소 | 입력 | 기능 | 출력 |
|---|---|---|---|
| `compose.yaml` | `.env` (`MYSQL_*`) | mysql(healthy) → migrate(exit 0) → backend 순서로 기동 | 실행 중인 스택 |
| `mysql` 서비스 | `.env` | MySQL 8.4, healthcheck | `./mysql-data`에 영속화 (컨테이너를 다시 만들어도 유지) |
| `migrate` 서비스 | `DATABASE_URL` | `backend/migrations` 적용 후 종료 | exit 0이면 backend 시작 |
| `backend` 서비스 | `DATABASE_URL` | `cargo watch`로 저장 시 재빌드·재시작 | `127.0.0.1:3000` |

- [x] `.env.example` → `.env` 복사 후 시작. `MYSQL_*`는 `mysql-data/`가 비어 있을 때만 적용
- [x] DB 초기화: 스택을 내린 뒤 `mysql-data/` 삭제
- [x] `depends_on`은 compose가 띄울 때만 순서를 보장 → 앱 쪽에서 `connect_lazy`로 보완 (`up --no-deps backend`로 재현)

### 입력 파일 (2주차) 🔶

- [x] `backend/fixtures/`에 작은 합성 로그 샘플 (실제 업무 로그는 저장소에 넣지 않음)
- [x] 입력 디렉터리를 backend에 **read-only bind mount** (`./backend/fixtures` → `/data/input`, `INPUT_DIR`)
- [x] `.dockerignore`에도 같은 입력 경계 적용 (11주차: 허용 목록이라 `fixtures/`는 이미지에 안 들어감)

### 정상 종료 연동 (10주차) ✅

- [x] compose `stop_grace_period`를 앱의 정리 시간보다 길게 (20s > 앱 최대 16s). 개발 compose는 PID 1이 sh라 `compose stop`의 SIGTERM이 앱에 안 닿음 → 11주차 실행 이미지에서 확인 (job-989 exit 0, `-t 3`이면 job-990 exit 137)

### 실행용 이미지 (11주차) ✅

- [x] 멀티스테이지 Dockerfile (`backend/Dockerfile`), 실행 이미지는 non-root (uid 10001), 앱이 PID 1 (exec 형식 CMD)
- [x] volume · 설정 · migration 실행 순서 정리, 비밀값이 이미지에 들어가지 않게 (`compose.image.yaml`: 같은 이미지의 `/app/migrate` → backend, 입력만 read-only mount, 설정은 실행 때 환경 변수, `.dockerignore` 허용 목록)
- [x] ARM64 검증 (Mac에서 빌드·실행). AMD64는 배포 대상이 정해지면
- [ ] ⏸ **앱 계정(DML)과 migration 계정(DDL) 분리** (1주차에서 보류)
- [ ] ⏸ `./mysql-data` bind mount는 macOS에서 `lower_case_table_names=2`로 동작. Linux 배포(값 0)와의 차이 검토, named volume 검토

**완료 기준:** 새 컨테이너 환경에서 같은 compose 명령으로 재현되고 비밀값이 이미지에 없습니다.

### 통합 검증 (12주차) ✅

- [x] 실행 수 · DB pool · CPU 자원 한도를 바꿔 가며 관찰 (`experiment-concurrency.sh`·`experiment-cpu.sh`·`experiment-pool.sh`)
- [x] 정상 · 포화 · 취소 · DB 장애 · 재시작 · 종료 통합 시나리오, 재현 스크립트(`backend/scripts/`, `run-all.sh`로 5개)
- [x] README 완성 (사용자 흐름 → API → 상태 → task/thread 구조 → 규칙과 증거 → 시나리오·실험)

**완료 기준:** 원인과 결과를 Job trace, DB 레코드, HTTP 응답으로 함께 설명합니다.

### 선택 확장 (첫 완성본 이후)

| 항목 | 예상 기간 | 위치 |
|---|---|---|
| React 화면 (접수 폼, 목록, 진행량, 취소 버튼, GET polling) | 2~3주 | `frontend/`, compose 선택 profile |
| Kubernetes 배포 (1 replica + Recreate, probe, migration Job, PVC) | 2~4주 | `infra/` |
| idempotency key, SSE, 다중 replica claim/lease | 미정 | backend |
| 보충 (11주차에 나온 후보, 직접 쓰는 Rust): `/debug/*`를 cargo feature로 숨기기 · 바이너리 healthcheck 모드 · SIGINT도 정상 종료 | 1~2주 | backend |

순서 (2026-11-14 결정): 12주차까지 일정대로 첫 완성본을 끝낸 뒤 다음 phase에서 **React 화면을 먼저** 하고(전체 흐름을 화면에서 자연스럽게 보기 위해), 이어서 보충 항목을 진행한다.

---

## 6. 첫 완성본 인수 기준

- [x] Compose에서 빌드 · migration · 테스트 · 실행을 재현하고, MySQL 기록이 컨테이너 재생성 후에도 남는다. (실행 이미지, `cargo test` 40개, `mysql-data`)
- [x] 실행 수와 대기 수가 설정된 한도를 지키며 포화 시 명시적으로 거절한다. (`scenario-saturation.sh`)
- [x] 취소 요청 접수와 실제 종료를 구분하고 완료 상태를 한 번만 확정한다. (`scenario-cancel.sh`, version 2)
- [x] 파일 오류와 task panic을 추적하고 다른 Job의 처리를 유지한다. (`scenario-failure.sh`)
- [x] 종료 시 새 접수를 차단하고 대기 및 실행 작업의 처리 결과를 확인한다. (`scenario-shutdown.sh` 1·2부)
- [x] DB 장애 · 재시작 복구 · 취소 · 과부하 · SIGTERM 시나리오와 이미지 빌드 검증이 남아 있다. (`backend/scripts/`, 11주차)
- [x] 코드의 Future, task, OS thread, 소유권, wake와 poll 관계를 설명한다. (README "내부 구조", 12주차 그려 보기·자원 실험. 백지에서 다시 그리기는 개인 복습으로)

## 7. 저장소 메모

| 항목 | 언제 |
|---|---|
| 이전 이름 없는 MySQL 볼륨 정리 (`docker volume ls -f dangling=true`) | 직접 판단 |
| `.gitignore`의 `docs/` — 계획서 docx는 첫 커밋에 들어가 계속 추적됨. 주간 기록은 `notes/`에 두기로 함 | 해결 |
| 코드 수준 메모 | [`backend/PLAN.md`](backend/PLAN.md#코드-메모) |
