# 11주차 기록 — 실행용 이미지 (앱이 PID 1)

- 기간: 2026-11-14
- 커밋: `bb253ca`(10주차) 이후 11주차 (이 기록과 함께 커밋)
- 계획: [`PLAN.md`](../PLAN.md) "실행용 이미지 (11주차)", [`backend/PLAN.md`](../backend/PLAN.md) 11주차
- 선행 실습(lab 밖): `build-lab/` — release 최적화, `include_str!`

## 큰 그림 — 10주차와 무엇이 다른가

```
10주차 (개발 compose)  docker compose stop ─SIGTERM─► PID 1 = sh -c "cargo watch …"  ✗ 앱까지 안 감 → 20초 뒤 SIGKILL
                        실험은 pkill -TERM으로 앱에 직접 보냄
11주차 (실행 이미지)   docker compose stop ─SIGTERM─► PID 1 = /app/async-job-lab     ✓ 10주차 정상 종료가 그대로 동작
```

코드(Rust)는 한 줄도 바꾸지 않았다. **무엇을, 어떻게 실행하나**만 바꿨다.

| | 개발 compose (`compose.yaml`) | 실행 이미지 (`+ compose.image.yaml`) |
|---|---|---|
| 이미지 | `rust:1-bookworm` (컴파일러 포함) | `debian:bookworm-slim` + 바이너리 2개 (106MB) |
| 소스 | bind mount, 컨테이너 안에서 `cargo watch` | 없음. 이미지 만들 때 한 번 빌드 |
| 빌드 | debug (앱 20MB) | release (앱 5.7MB, migrate 2.8MB) |
| 사용자 | root | `app` (uid 10001) |
| PID 1 | `sh` | 앱 |

## 이번 주 진행 방식

1. 복습 → 2. 먼저 그려 보기 → 3. 짚기 → 4. 이번 주의 Rust(build-lab) → 5. 이미지(Claude 준비)·실험·노트

### 2. 먼저 그려 본 것과 짚은 곳

| 빈칸 | 내 답 | 짚은 것 |
|---|---|---|
| 1. 소스 → ? → ? → 실행 | 소스 → build → docker image → 실행 | ✅ 순서는 맞다. 다만 **build가 docker 안(builder 단계)에서** 일어나고, 결과 바이너리만 다음 단계로 복사된다 (multi-stage) |
| 2. 이미지에 있어야 / 없어도 | 있어야: `target/debug/` 실행 파일 / 나머지 전부 없어도 됨 | 방향은 맞다. debug가 아니라 **release**, 그리고 **바이너리 2개**(앱 + migrate). `migrations/`도 없어도 된다 — SQL이 migrate 바이너리 안에 들어 있다 |
| 3. migration은 언제, 누가 | DB 테이블이 없거나 바뀔 때 | **배포할 때마다 backend보다 먼저** migrate 바이너리가 실행된다. 이미 적용한 것은 `_sqlx_migrations` 표를 보고 건너뛰므로 매번 실행해도 안전하다 |
| 4. SIGTERM은 누구에게, PID 1은 | 실행 파일과 DB 모두 | 맞다 — 컨테이너마다 **각자의 PID 1**에 간다. compose는 의존 순서의 역순(backend → mysql)으로 멈춘다. backend 쪽 PID 1이 **앱이어야** 신호를 받는다 |

### 4. 이번 주의 Rust (build-lab)

| 실습 | 본 것 |
|---|---|
| debug vs release, 합계를 안 씀 | release **42ns** — 쓰지 않는 계산을 통째로 지움 |
| 합계를 출력 | 그래도 **42ns** — 입력이 상수라 컴파일할 때 답을 미리 계산해 둠 |
| 원소마다 `black_box` | debug **2.47s** vs release **113ms** (약 22배) |
| `include_str!` 후 파일을 옮기고 빌드 없이 실행 | 그대로 찍힘 — 내용이 **바이너리 안**에 있다 |
| 파일이 없는 채로 빌드 | 컴파일 오류 — 파일은 **컴파일할 때** 필요하다 |
| 재료가 아닌 파일(`hello-nouse.txt`)을 바꾸고 빌드 | 0.03s, 다시 컴파일 안 함 — cargo는 **재료로 기록된 파일만** 지켜본다 |

## 준비한 것 (Claude)

| 파일 | 하는 일 |
|---|---|
| [`backend/Dockerfile`](../backend/Dockerfile) | builder(`rust:1-bookworm`): `cargo build --release --locked --bins`, registry·target은 BuildKit 캐시 → runtime(`debian:bookworm-slim`): `/app/async-job-lab`, `/app/migrate`, `USER app`(uid 10001), `CMD ["/app/async-job-lab"]` |
| [`backend/.dockerignore`](../backend/.dockerignore) | 허용 목록: `Cargo.toml`, `Cargo.lock`, `build.rs`, `src/`, `migrations/`만 빌드 컨텍스트로 |
| [`compose.image.yaml`](../compose.image.yaml) | `compose.yaml` 위에 겹쳐 쓰는 파일. migrate·backend의 이미지와 실행 명령만 바꾼다 (`!reset`, `!override`). mysql·환경 변수·`stop_grace_period`는 그대로 |

```bash
docker compose -f compose.yaml -f compose.image.yaml up -d --build
```
`up`할 때는 `-f` 두 개를 같이 준다 (없으면 개발용 `cargo watch`로 돌아간다). `stop`·`logs`·`exec`·`ps`는 같은 컨테이너를 가리키므로 `-f` 없이도 된다.

## 실험

`.env`에 `JOB_CHUNK_BYTES=50`, `JOB_CHUNK_DELAY_MS=500` → Job 하나 약 8.5초, 유예 5초.

### 실험 1 — 이미지 확인

```
/proc/1/cmdline   /app/async-job-lab            ← PID 1이 앱 (셸 없음)
id                uid=10001(app) gid=999(app)    ← root 아님
/app              async-job-lab 5,689,312B, migrate 2,787,872B, 소유자 root, rwxr-xr-x
image             async-job-lab:local 106MB
```
- 앱 바이너리: debug 20MB → release 5.7MB.
- 이미지 106MB의 대부분은 `debian:bookworm-slim`. 우리 것은 8.5MB.
- 바이너리 소유자가 root이고 앱은 `app`이다 → 실행은 되지만 바이너리를 고칠 수는 없다 (의도한 것).

### 실험 2 — `docker compose stop` (job-989)

```
18:40:36.614  job started job_id=job-989
18:40:37.798  SIGTERM received, shutting down                       ← compose stop의 신호를 앱이 직접 받음
18:40:37.798  shutdown: stop claiming, waiting for running jobs grace=5s
18:40:42.802  shutdown: grace period over, stopping running jobs    ← 5.004초
18:40:42.808  final state saved outcome=shutdown 650B
18:40:42.808  manager exits → manager finished → bye
docker compose ps -a   Exited (0)
GET job-989            failed / shutdown / 650B
```
10주차 실험 2와 같은 흐름·같은 값. 다른 점은 **`pkill` 없이 `docker compose stop` 한 번**이라는 것.

### 실험 3 — `docker compose stop -t 3` (job-990)

docker가 기다리는 시간(3초)을 앱의 유예(5초)보다 짧게 했다.

```
18:46:04.601  job started job_id=job-990
18:46:05.736  SIGTERM received, shutting down
18:46:05.736  shutdown: stop claiming, waiting for running jobs grace=5s
              (끝 — grace over도, final state saved도, bye도 없음)
docker compose ps -a   Exited (137)                                  ← 128 + 9 (SIGKILL)

재시작
18:51:15.448  manager started owner=7fa212844226                     ← 989 때와 같은 owner
18:51:15.456  WARN recovery: interrupted jobs marked failed (process_interrupted) interrupted=["job-990"]
18:51:15.456  recovery done interrupted=1 cancelled=0 queued=0
GET job-990   failed / process_interrupted / 400B
```

### 두 종료 비교 (완료 기준)

| | job-989 (`stop`, 20초 대기) | job-990 (`stop -t 3`) |
|---|---|---|
| 앱이 받은 신호 | SIGTERM | SIGTERM → 3초 뒤 SIGKILL |
| 로그 끝 | `bye` | `waiting for running jobs` |
| 종료 코드 | 0 | 137 |
| 최종 상태를 쓴 쪽 | 종료하던 앱 자신 (10주차) | 다음에 시작한 앱의 복구 (9주차) |
| error_code | `shutdown` | `process_interrupted` |
| 진행량 | 650B — 멈춘 순간 (13청크, 6.2초) | 400B — 마지막 checkpoint (8청크, 약 08.6), 그 뒤 약 0.1초분은 잃음 |

## 질문과 답

**1. 왜 이미지를 두 단계(builder → runtime)로 나누나?**
빌드에는 컴파일러·의존성 소스·`target/`(수 GB)가 필요하지만 실행에는 바이너리만 필요하다. 한 단계면 그 전부가 실행 이미지에 남는다. 두 단계로 나누면 builder에서 만든 바이너리만 `COPY --from=builder`로 옮긴다 → 106MB, 그중 우리 것은 8.5MB.

**2. 왜 실행 이미지에 `migrations/`가 없어도 되나?**
`sqlx::migrate!()`가 `include_str!`처럼 **컴파일할 때** SQL을 migrate 바이너리 안에 넣는다. build-lab에서 파일을 옮긴 뒤에도 바이너리가 내용을 찍은 것과 같다. 그래서 `migrations/`는 builder에만 복사한다.

**3. 그러면 `build.rs`의 `rerun-if-changed=migrations`는 왜 필요한가?**
cargo는 재료로 기록된 파일만 지켜본다 (`hello-nouse.txt`를 바꿔도 0.03s, 다시 컴파일 안 함). `include_str!`는 파일 하나를 재료로 기록하지만, `migrate!()`는 **폴더**를 읽으므로 새 SQL 파일이 생겨도 cargo가 모른다. `build.rs`로 "이 폴더가 바뀌면 다시 빌드"를 직접 알린다.

**4. 왜 release인가?**
같은 일에 debug 2.47s, release 113ms (build-lab). 바이너리도 20MB → 5.7MB. 함정: 결과를 안 쓰거나 입력이 상수면 release는 계산을 지우거나 미리 해 둔다 (42ns) — 속도를 잴 때는 `black_box`.

**5. 왜 `CMD`를 JSON 배열(exec 형식)로 썼나?**
`CMD ["/app/async-job-lab"]`는 셸 없이 앱을 바로 실행한다 → 앱이 PID 1 (실험 1). `CMD /app/async-job-lab`(셸 형식)이면 `/bin/sh -c`가 PID 1이 되고, sh는 받은 SIGTERM을 자식에게 넘기지 않는다 — 10주차 개발 compose의 `sh -c "cargo watch …"`와 같은 문제.

**6. `stop_grace_period`(20s)는 왜 앱의 16초보다 길어야 하나?**
docker는 SIGTERM 뒤 그만큼 기다리고 SIGKILL한다. 짧으면 앱이 정리하는 도중에 끊긴다 — 실험 3(`-t 3`)이 그 장면: 로그는 `waiting`에서 끝나고 137, 상태는 다음 시작의 복구가 쓴 `process_interrupted`, 진행량은 checkpoint 값. 10주차에 만든 정상 종료가 쓰이지 못한다.

**7. 왜 root가 아닌 사용자로, 그리고 바이너리는 root 소유로?**
앱이 뚫려도 컨테이너 안에서 root 권한을 얻지 못한다. 바이너리는 root 소유 `rwxr-xr-x`라 `app`은 실행만 하고 바꿀 수 없다. 앱이 쓰는 곳은 DB뿐이고 입력은 read-only mount라 쓰기 권한이 필요 없다.

**8. 왜 `debian:bookworm-slim`인가? (더 작은 alpine·scratch가 아니라)**
바이너리가 glibc에 동적 링크되어 있다. builder(`rust:1-bookworm`)와 같은 Debian 버전이면 그대로 실행된다. alpine(musl)·scratch로 가려면 musl 타깃으로 정적 빌드해야 한다. sqlx에 TLS를 켜지 않았으므로 OpenSSL·ca-certificates는 필요 없다.

**9. 비밀값이 이미지에 안 들어간다는 것은 어떻게 아나?**
`.dockerignore`가 허용 목록이라 `Cargo.toml`·`Cargo.lock`·`build.rs`·`src/`·`migrations/` 말고는 빌드에 넘어가지 않는다. `.env`는 빌드 컨텍스트(`backend/`) 밖에 있다. `DATABASE_URL` 등은 이미지가 아니라 **실행할 때** compose가 환경 변수로 넣는다.

**10. 재시작 뒤 owner가 989 때와 같은 이유는?**
`up -d`가 멈춘 컨테이너를 새로 만들지 않고 다시 시작했기 때문에 hostname(=owner_id)이 그대로다. 9주차 복구에서 owner_id로 거르지 않은 이유 — 같은 이름이 다시 살아나므로 "내 것이 아닌 running"으로 구분할 수 없다.

## 남은 질문

- **AMD64:** ARM64(Mac)에서만 빌드·실행했다. 배포 대상이 정해지면 `--platform linux/amd64` 빌드.
- **`/debug/*` endpoint:** 실행 이미지에도 그대로 들어 있다. 지울지, feature로 숨길지.
- **DB 계정 분리:** 앱(DML)과 migration(DDL)이 같은 계정. 이미지로 나뉘었으니 분리하기 좋은 시점.
- **`mysql-data` bind mount:** macOS에서 `lower_case_table_names=2`. Linux 배포에서는 0 → named volume 검토.
- **backend healthcheck:** slim 이미지에 curl이 없다. compose healthcheck를 넣으려면 도구를 추가하거나 바이너리에 확인 모드를 넣어야 한다.
- **이미지 크기 더 줄이기:** `strip`, `lto`, distroless 등 — 지금은 필요 없음.

## 다음 주 목표

12주차: 통합 검증과 문서. 실행 수·DB pool·CPU 한도를 바꿔 가며 관찰하고, 정상·포화·취소·DB 장애·재시작·종료를 한 번에 재현하는 스크립트(`backend/scripts/`)와 README를 완성한다. 실행 이미지(`compose.image.yaml`) 위에서 진행한다.
