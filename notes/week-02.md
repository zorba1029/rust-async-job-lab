# 2주차 기록 — 청크 단위 파일 분석과 thread 관찰

- 기간: 2026-10-12 ~ 10-17
- 커밋: `bed12ee` (`LineAnalyzer`) → `5b5af39`·`d3d773a` (리뷰 반영, 개념 정리) → `6df8099` (파일 읽기, 경로 검증) → `31cfb8b` (`/debug/*` 관찰용 endpoint)
- 계획: [`backend/PLAN.md`](../backend/PLAN.md) 2주차

## 이번 주 구현

| 항목 | 입력 → 출력 |
|---|---|
| `LineAnalyzer::feed` / `finish` | 바이트 청크들 → `Stats { bytes_read, lines_scanned, matching_lines }` / `InvalidUtf8`, `LineTooLong` |
| `resolve_input_path` | 입력 디렉터리 + 사용자 경로 → 검증된 경로 / `InvalidPath` |
| `analyze_file` | 경로, 검색어, `AnalyzeOptions { max_line_bytes, chunk_bytes, chunk_delay }` → `Stats` / `AnalyzeFileError` |
| `GET /debug/analyze` | query → 200 JSON / 400·404·422·500 + `{"error": code}` |
| `GET /debug/block`, `/debug/block_offload` | `ms` → 처리한 thread ID |
| 입력 파일 | `backend/fixtures/sample.log` → 컨테이너 `/data/input` (read-only, `INPUT_DIR`) |

테스트 25개 (`docker compose exec backend cargo test analyzer`). 대부분 청크 크기를 1바이트부터 전체 길이까지 바꿔 가며 같은 결과인지 확인한다.

## 구현하며 막힌 곳

- **`feed`의 루프:** 변수 하나(`rest`)가 "이번 행"과 "남은 입력"을 동시에 맡아서, 1차 시도는 `'\n'` 뒤를 행으로 처리했고 2차 시도는 뒤의 입력을 잃었다. 슬라이스 두 개(`line`, `rest`)로 나눠 해결.
- **통과했지만 틀린 테스트:** `"\n\n"`, `"a\nb\n"` 테스트가 숫자만 우연히 맞았다. 검색어가 자리 채우기(`"E"`)라 내용 오류가 드러나지 않았다.
- **빈 문자열 경로:** `components()`가 조각을 하나도 내지 않아서 "나쁜 조각이 없으면 통과" 방식으로는 `""`이 통과했다. 허용 목록(`Normal`만 허용) + `Normal` 개수 확인으로 해결.

## 확인한 동작과 근거

**관찰 실험** (worker_threads = 2)

| 실험 | 요청 | 기다리는 방식 | 결과 | `/health` |
|---|---|---|---|---|
| 1 | analyze 1개, 50B × 17청크 × 500ms | `tokio::time::sleep().await` | 8.58초 | 10회 모두 2~3.6ms |
| 2 | analyze 4개 동시, 각 9청크 × 200ms | 같음 | 4개 모두 1.86초 | — |
| 3a | block 5초 × 2개 동시 | `std::thread::sleep` (worker 위) | 5초 | **4.5초** |
| 3b | block 2초 × 3개 동시 | 같음 | 2초, 2초, **4초** | — |
| 3c | block_offload 5초 × 3개 동시 | `std::thread::sleep` (blocking pool) | 3개 모두 5초 | 3ms |

- 3c 응답: handler thread는 worker 2·3, sleep thread는 4·5·6.
- `tokio::time::sleep`으로 바꾼 `debug_block`도 `/health` 3.6ms로 돌아왔다. 다만 진짜 일(CPU 계산, 동기 라이브러리)은 이렇게 바꿀 수 없어 `spawn_blocking`이 필요하다.

**Probe 로그: `file.open`, `file.read`**
- 824바이트 파일에서도 매번 `Pending` 1번 → `Ready`. 파일 끝의 0바이트 읽기도 같다.
- Pending과 Ready의 worker가 다른 경우가 많다 (3 → 2).
- 첫 `file.open` poll이 2ms: 쉬던 blocking pool이 새 OS thread를 만드는 비용으로 추정.

**측정**
- 지연 0일 때도 `sleep(0)`을 부르면 테스트 전체 0.30s, 건너뛰면 0.04s. 타이머 해상도가 1ms라 `sleep(0)`도 청크마다 비용이 든다.

**curl**
- 200 `{"bytes_read":824,"lines_scanned":12,"matching_lines":3}`, 한글 검색어 `분석` → 1행
- 400 `invalid_path`(`../etc/passwd`), 400 `empty_pattern`, 404 `input_missing`
- `contains` 없음 → axum `Query`가 우리 코드 전에 400 (text/plain)
- `chunk_bytes=100&delay_ms=200` → 1.84초 (청크 9개)

## 설명할 수 있게 된 것

- **`'\n'`으로 나누면 UTF-8이 안전한 이유:** 멀티바이트 문자의 모든 바이트는 1로 시작(0x80 이상)하므로 0x0A는 문자 안에 나올 수 없다. 청크 경계는 문자를 자르지만, 검사는 완성된 행에만 한다. UTF-16에서는 성립하지 않는다.
- **`read`의 `n < chunk_bytes`는 파일 끝이 아니다:** `read`는 "최대" 버퍼 크기만큼 읽는다. 부분 읽기가 있으므로 `n == 0`만 끝이다.
- **메모리:** `chunk_bytes + max_line_bytes`에 비례하고 파일 크기와 무관하다. `read_to_end`는 파일 크기에 비례한다.
- **`tokio::fs`가 blocking pool을 쓰는 이유:** 일반 파일은 epoll로 기다릴 수 없다. 그래서 동기 read를 별도 OS thread에서 실행하고, 끝나면 그 thread가 Waker를 깨운다. Waker 출처 네 번째: **blocking pool 작업 완료**.
- **동시성 ≠ 병렬성:** worker 2개가 같은 순간에 실행하는 것은 2개뿐이지만, Pending으로 기다리는 task는 몇 개든 함께 진행된다. W(worker 수)는 N(동시 실행 수)을 제한하지 않는다.
- **선점이 없다:** Tokio는 실행 중인 poll을 빼앗지 못한다. `.await` 없이 오래 걸리는 일은 그 worker를 막는다. worker 수를 늘리면 "모든 worker가 막히는 데 필요한 요청 수"가 늘어날 뿐이다.

## 수명과 소유권

- **`line`과 `rest`:** 둘 다 `chunk`를 빌린 슬라이스라 복사가 없다. `pending`이 비어 있으면 `chunk` 슬라이스를 그대로 검사한다 (할당은 청크당 최대 1번).
- **`pending: Vec<u8>`:** `chunk`는 `feed`가 끝나면 호출자가 버퍼를 재사용하므로, 다음 호출까지 남길 바이트는 복사해서 소유해야 한다.
- **`std::mem::take(&mut self.pending)`:** `&self.pending`을 빌린 채 `&mut self`인 `complete_line`을 부를 수 없다(E0502). 빌림 검사기는 함수 본문이 아니라 시그니처를 본다. 그냥 move하면 `self`가 "구멍 난 값"이 되어 통째로 빌릴 수 없다. `take`는 빈 `Vec`과 맞바꿔 꺼내며 복사가 없다.
- **`finish(self)`:** 값으로 받으므로 호출하면 analyzer가 move된다. 그 뒤의 `feed`는 컴파일되지 않는다(E0382). "마지막 호출"을 타입으로 강제한다. (sqlx `Transaction::commit(self)`도 같은 패턴)
- **`spawn_blocking(move || ...)`:** 클로저가 다른 thread에서 실행되므로 `'static`이어야 한다. `query`를 빌리지 않고 `ms`(`u64`)를 복사해 넘긴다.
- **`?`와 `From`:** `Ok(analyzer.finish()?)`는 `Result<Stats, AnalyzeError>`를 벗겨 `Stats`를 꺼내고, 오류는 `From`으로 `AnalyzeFileError`로 바꿔 즉시 반환한 뒤, 성공 값을 다시 `Ok`로 감싼다.
- **`map_err`:** handler에서는 `From` 대신 그 자리에서 `ApiError`로 바꾼다. `?`로 일찍 반환하면 함수 끝의 로그가 찍히지 않는다.

## 남은 질문

- `'\n'`이 들어간 검색어는 어떤 행에도 매칭되지 않는다. `new()`에서 거절할지 → 3주차 `POST /jobs` 400과 함께.
- `concat`(`pending`이 있을 때) 대신 버퍼 재사용 → 큰 파일로 측정해 보고 결정.
- 응답 형식 통일: `Query` 추출 실패는 axum의 text/plain 400 → 3주차 `error.rs`.
- `error_response`가 `err.code()` 문자열로 `match`한다. 오타는 컴파일러가 잡지 못한다. enum variant로 `match`할지.
- `/debug/*` endpoint를 언제 정리할지 → 11주차.
- 입력 디렉터리 안의 심볼릭 링크는 글자 검사로 막지 못한다 (지금은 범위 밖).

## 다음 주 목표

3주차: `POST /jobs`가 Queued 레코드를 DB에 commit한 뒤에만 202를 반환하고, `GET /jobs/{id}`로 저장된 상태를 조회한다. backend를 재시작해도 기록이 남는지 확인한다.
