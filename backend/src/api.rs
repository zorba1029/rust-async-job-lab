// HTTP Router와 handler.

use axum::{
    Json, Router,
    extract::{FromRef, Path, Query, State, rejection::JsonRejection},
    http::StatusCode,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use sqlx::MySqlPool;
use std::time::Duration;
use std::{path::PathBuf, rc::Rc, time::Instant};

use crate::{clock::{self, with_kst_offset}, manager::AdmitRequest, repository::request_cancel};
use crate::error::ApiError;
use crate::manager::ManagerHandle;
use crate::model::{CancelAccepted, CreateJobRequest, JobAccepted, JobId, JobStatus, JobView};
use crate::probe::Probe;
use crate::repository::{self, CancelOutcome, JobRow};
use crate::analyzer::{self, AnalyzeFileError, AnalyzeOptions, Stats};
use tokio_util::sync::CancellationToken;
use tower_http::trace::{DefaultMakeSpan, DefaultOnResponse, TraceLayer};
use tracing::{Level, debug, info, warn, error};

/// handler들이 공유하는 상태. Router에 한 번 넣으면 요청마다 clone되어 전달된다.
#[derive(Clone)]
pub struct AppState {
    pub pool: MySqlPool,
    /// 입력 로그 디렉터리 (INPUT_DIR, compose: ./backend/fixtures → /data/input read-only)
    pub input_dir: PathBuf,
    /// Job Manager에게 통지를 보내는 손잡이 (4주차)
    pub manager_handle: ManagerHandle,
    /// 7주차: 새 Job의 실행 예산 (JOB_TIMEOUT_MS, 기본 DEFAULT_JOB_TIMEOUT_MS)
    pub job_timeout_ms: u32,
    /// 10주차: 종료 시작 스위치 (main이 SIGTERM을 받으면 cancel). create_job·ready가 보고 503을 낸다.
    pub shutdown: CancellationToken,
}

/// 10주차: handler가 AppState 전체 대신 종료 스위치만 꺼내 쓰도록 하는 newtype.
// CancellationToken을 그대로 FromRef하지 않는 이유: 나중에 token이 하나 더 생기면 타입만으로 구분할 수 없다.
#[derive(Clone)]
pub struct ShutdownSignal(pub CancellationToken);

impl FromRef<AppState> for ShutdownSignal {
    fn from_ref(state: &AppState) -> Self {
        ShutdownSignal(state.shutdown.clone())
    }
}

/// 7주차: create_job이 AppState 전체 대신 실행 예산만 꺼내 쓰도록 하는 newtype.
#[derive(Clone, Copy)]
pub struct JobTimeout(pub u32);

impl FromRef<AppState> for JobTimeout {
    fn from_ref(state: &AppState) -> Self {
        JobTimeout(state.job_timeout_ms)
    }
}

// 기존 handler는 State<MySqlPool>을 그대로 쓸 수 있다. axum이 AppState에서 pool만 꺼내 준다.
impl FromRef<AppState> for MySqlPool {
    fn from_ref(state: &AppState) -> Self {
        state.pool.clone()
    }
}

impl FromRef<AppState> for ManagerHandle {
    fn from_ref(state: &AppState) -> Self {
        state.manager_handle.clone()
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/debug/slow", get(slow))
        .route("/debug/analyze", get(debug_analyze))
        .route("/debug/block", get(debug_block))
        .route("/debug/block_offload", get(debug_block_offload))
        .route("/jobs", post(create_job))
        .route("/jobs/{id}", get(read_job))
        .route("/jobs/{id}/cancel", post(cancel_job))
        // 8주차: 요청마다 request{method, uri} span을 열고, 응답 때 status·latency를 한 줄 남긴다.
        //   handler 안의 로그는 이 span 안에서 찍히므로 어느 요청의 로그인지 보인다.
        //   5xx는 on_failure(기본 ERROR)로도 한 줄 더 남는다.
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(DefaultMakeSpan::new().level(Level::INFO))
                .on_response(DefaultOnResponse::new().level(Level::INFO)),
        )
        .with_state(state)
}

async fn check_db(pool: &MySqlPool) -> Result<(), sqlx::Error> {
    // 기존 동기 진단 코드라고 가정 한다.
    let label = Rc::new(String::from("rediness"));
    // Rc는 !Send라서 .await 지점을 넘어 살아 있으면 Future 전체가 !Send가 된다.
    // await 전에 Rc를 소비해 Send인 String으로 바꿔 둔다(같은 이름으로 shadowing).
    let label: String = Rc::unwrap_or_clone(label);
    let sql = format!("/* probe:{} */ SELECT 1", label);

    let mut conn = Probe::new("ready.acquire", pool.acquire()).await?;

    Probe::new("ready.query", sqlx::query(&sql).execute(&mut *conn)).await?;

    debug!(%label, "ready: check finished");
    Ok(())
}

async fn health() -> StatusCode {
    StatusCode::OK
}

// async fn ready(State(pool): State<MySqlPool>) -> StatusCode {
//     // TODO: 연결확보와 쿼리 실행 전체에  200ms 시간 제한을 적용하세요
//     // let mut conn = match pool.acquire().await {
//     //     Ok(conn) => conn,
//     //     Err(_) => return StatusCode::SERVICE_UNAVAILABLE,
//     // };

//     // match sqlx::query("SELECT 1").execute(&mut *conn).await {
//     //     Ok(_) => StatusCode::OK,
//     //     Err(_) => StatusCode::SERVICE_UNAVAILABLE,
//     // }

//     tokio::select! {
//         biased;

//         _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {
//             StatusCode::SERVICE_UNAVAILABLE
//         }

//         result = async {
//             let mut conn = match pool.acquire().await {
//                 Ok(conn) => conn,
//                 Err(_) => return StatusCode::SERVICE_UNAVAILABLE,
//             };

//             match sqlx::query("SELECT 1").execute(&mut *conn).await {
//             // match sqlx::query("SELECT SLEEP(1)").execute(&mut *conn).await {
//                 Ok(_) => StatusCode::OK,
//                 Err(_) => StatusCode::SERVICE_UNAVAILABLE,
//             }
//         } => result
//     }
// }
async fn ready(
    State(pool): State<MySqlPool>,
    State(ShutdownSignal(shutdown)): State<ShutdownSignal>,
) -> StatusCode {
    // 10주차: 종료 중이면 DB를 보지 않고 503. 앞단(로드밸런서 등)이 이 인스턴스로 새 요청을 보내지 않게 한다.
    if shutdown.is_cancelled() {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    tokio::select! {
        biased;

        result = check_db(&pool) => {
            match result {
                Ok(()) => StatusCode::OK,
                Err(_) => StatusCode::SERVICE_UNAVAILABLE,
            }
        }

        _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

// async fn slow(State(pool): State<MySqlPool>) -> StatusCode {
//     let mut conn = match pool.acquire().await {
//         Ok(conn) => conn,
//         Err(_) => return StatusCode::SERVICE_UNAVAILABLE,
//     };

//     println!("slow: connection acquired");

//     // MySql 서버에서 느리 쿼리를 재현한다.
//     let result = sqlx::query("SELECT SLEEP(10)")
//         .execute(&mut *conn)
//         .await;

//     println!("slow: query finished");

//     match result {
//         Ok(_) => StatusCode::OK,
//         Err(_) => StatusCode::SERVICE_UNAVAILABLE,
//     }
// }
async fn slow(State(pool): State<MySqlPool>) -> StatusCode {
    let start = Instant::now();
    let mut conn = match Probe::new("db.acquire", pool.acquire()).await {
        Ok(conn) => conn,
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE,
    };
    let connected = Instant::now();
    let connected_ts = connected.duration_since(start).as_micros();
    info!(connected_us = connected_ts, "slow: connection acquired");

    // MySql 서버에서 느린 쿼리를 재현한다.
    let result = Probe::new(
        "db.query",
        sqlx::query("SELECT SLEEP(10)").execute(&mut *conn),
    )
    .await;
    let finished = Instant::now();
    let finished_ts = finished.duration_since(connected).as_millis();
    info!(connected_us = connected_ts, finished_ms = finished_ts, "slow: query finished");

    match result {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

// ---------------------------------------------------------------------------
// 2-4 관찰 실험용 endpoint
// ---------------------------------------------------------------------------

/// GET /debug/analyze?file=sample.log&contains=ERROR[&chunk_bytes=4&delay_ms=200]
#[derive(Deserialize)]
struct AnalyzeQuery {
    file: String,
    contains: String,
    chunk_bytes: Option<usize>,
    delay_ms: Option<u64>,
}

#[derive(Serialize)]
struct ErrorBody {
    error: &'static str,
}

/// 2-4 디버그 endpoint 전용 오류 응답. Job API는 crate::error::ApiError를 쓴다.
type DebugError = (StatusCode, Json<ErrorBody>);

async fn debug_analyze(
    State(state): State<AppState>,
    Query(query): Query<AnalyzeQuery>,
) -> Result<Json<Stats>, DebugError> {
    // 경로 검증 → 옵션 구성 → 분석. 오류는 map_err로 그 자리에서 DebugError로 바꾸고 ?로 반환한다.
    // ?로 일찍 반환하면 아래 END 로그는 찍히지 않는다 (오류 요청은 BEGIN만 남는다).
    // 관찰(2-4): 분석 중 file.open/file.read는 매번 Pending → blocking pool이 깨움 → 다른 worker에서
    //   Ready가 되기도 한다. 그래서 BEGIN과 END의 thread가 다를 수 있다.
    // --
    info!(file = %query.file, "debug_analyze: begin");
    // --
    // let input_path = match analyzer::resolve_input_path(&state.input_dir, &query.file) {
    //     Ok(path_buf) => path_buf,
    //     Err(e) => return Err(error_response(&e))
    // };
    let input_path = analyzer::resolve_input_path(&state.input_dir, &query.file)
        .map_err(|e| error_response(&e))?;

    let mut options = AnalyzeOptions::default();

    // --
    // if let Some(chunk_bytes) = query.chunk_bytes {
    //     options.chunk_bytes = chunk_bytes;
    // }
    options.chunk_bytes = query.chunk_bytes.unwrap_or(analyzer::DEFAULT_CHUNK_BYTES);

    // --
    // if let Some(delay_ms) = query.delay_ms {
    //     options.chunk_delay = Duration::from_millis(delay_ms * 1000 as u64);
    // }
    options.chunk_delay = Duration::from_millis(query.delay_ms.unwrap_or_default());

    // --
    // let anal_result = match analyzer::analyze_file(&input_path, &query.contains, options).await {
    //     Ok(stats) => stats,
    //     Err(e) => return Err(error_response(&e)),
    // };
    let anal_result = analyzer::analyze_file(&input_path, &query.contains, options, None)
        .await
        .map_err(|e| error_response(&e))?;

    info!(file = %query.file, "debug_analyze: end");
    Ok(Json(Stats {
        bytes_read: anal_result.bytes_read,
        lines_scanned: anal_result.lines_scanned,
        matching_lines: anal_result.matching_lines,
    }))
}

/// AnalyzeFileError를 HTTP 상태와 {"error": code} 본문으로 바꾼다.
fn error_response(err: &AnalyzeFileError) -> DebugError {
    //   invalid_path, empty_pattern       → 400 BAD_REQUEST        (요청이 잘못됨)
    //   input_missing                     → 404 NOT_FOUND
    //   invalid_utf8, line_too_long       → 422 UNPROCESSABLE_ENTITY (파일은 있지만 내용이 규칙에 어긋남)
    //   그 밖 (io_error)                  → 500 INTERNAL_SERVER_ERROR
    // 상태 코드는 HTTP 첫 줄이 이미 알려 준다. 본문에는 그 안의 구체적인 이유(err.code())를 넣는다.
    // 이 코드는 이후 jobs.error_code에 저장할 값과 같다.
    // --------------
    // let status = match err.code() {
    //     "invalid_path" | "empty_pattern" =>
    //         (StatusCode::BAD_REQUEST, Json(ErrorBody { error: "BAD_RQUEST" })),
    //     "input_missing" =>
    //         (StatusCode::NOT_FOUND, Json(ErrorBody { error: "NOT_FOUND" })),
    //     "invalid_utf8" | "line_too_long" =>
    //         (StatusCode::UNPROCESSABLE_ENTITY, Json(ErrorBody { error: "UNPROCESSABLE_ENTITY" })),
    //     _ => (StatusCode::INTERNAL_SERVER_ERROR, Json(ErrorBody { error: "INTERNAL_SERVER_ERROR" })),
    // };
    //-- Json(ErrorBody { ... }) 반복 제거
    let status = match err.code() {
        "invalid_path" | "empty_pattern" => StatusCode::BAD_REQUEST,
        "input_missing" => StatusCode::NOT_FOUND,
        "invalid_utf8" | "line_too_long" => StatusCode::UNPROCESSABLE_ENTITY,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };

    (status, Json(ErrorBody { error: err.code() }))
}

/// GET /debug/block?ms=3000
#[derive(Deserialize)]
struct BlockQuery {
    ms: u64,
}

//-- test curl:
// for i in 1 2; do \
// curl -s -w " offload$i %{time_total}s\n" "localhost:3000/debug/block_offload?ms=5000" & \
// done; sleep 0.5; \
// curl -s -o /dev/null -w "health %{http_code} %{time_total}s\n" localhost:3000/health; wait
//--
/// 나쁜 예: async handler 안에서 thread를 직접 재운다.
async fn debug_block(Query(query): Query<BlockQuery>) -> String {
    // std::thread::sleep은 .await가 아니라 poll 안에서 thread를 그대로 멈춘다. Tokio는 poll을 중간에
    // 빼앗지 못하므로(협조형, 선점 없음) 그동안 이 worker는 다른 task를 처리하지 못한다.
    // 관찰(2-4, worker 2개): 5초 block 2개 도중 /health 4.5초. 2초 block 3개는 2, 2, 4초.
    // CPU 계산이나 동기 라이브러리 호출도 같은 방식으로 worker를 막는다.
    // --------------
    info!(delay_ms = query.ms, "debug_block: begin");
    std::thread::sleep(Duration::from_millis(query.ms)); //-- 나쁜 예: worker를 막음

    //-- [**] async로 시간을 잡아 먹지 않는다. 그러나, 여기 이 예제는 나쁜 예제를 보여주기 위해 아래 코드는 사용하지 않는다.
    // -- tokio::time::sleep(Duration::from_millis(query.ms)).await; //-- 비교: Pending으로 worker를 놓아 줌
    info!(delay_ms = query.ms, "debug_block: end");
    format!(
        "debug_block() RETURN - delay_ms={} on thread={:?}",
        query.ms,
        std::thread::current().id()
    )
}

//-- test curl:
// for i in 1 2 3; do \
// curl -s -w " offload$i %{time_total}s\n" "localhost:3000/debug/block_offload?ms=5000" & \
// done; sleep 0.5; \
// curl -s -o /dev/null -w "health %{http_code} %{time_total}s\n" localhost:3000/health; wait
//--
/// 같은 대기를 blocking 전용 thread pool에 맡긴다.
async fn debug_block_offload(Query(query): Query<BlockQuery>) -> String {
    // 막는 일은 그대로 두고 실행 위치만 blocking pool(별도 OS thread)로 옮긴다. handler는 JoinHandle을
    // .await하며 Pending을 반환하므로 worker가 풀려난다. 클로저는 다른 thread에서 실행되므로 'static이어야
    // 해서 query를 빌리지 않고 ms 값을 복사해 move로 넘긴다. JoinHandle의 결과는 Result (panic이면 Err).
    // 관찰(2-4): handler는 worker 2·3, sleep은 blocking thread 4·5·6. 5초 3개 모두 5초, /health 3ms.
    // tokio::fs의 read도 내부적으로 이 pool을 쓴다.
    // 주의: blocking pool은 thread를 계속 늘린다(기본 최대 512). 동시 실행 수는 직접 제한해야 한다(5주차).
    // -----
    let delay_ms = query.ms;
    let handler_thread_id = std::thread::current().id();
    info!(delay_ms, ?handler_thread_id, "debug_block_offload: begin");
    let result = tokio::task::spawn_blocking(move || {
        std::thread::sleep(Duration::from_millis(delay_ms));
        std::thread::current().id()
    })
    .await;

    let handler_thread_id = std::thread::current().id();
    match result {
        Ok(thread_id) => {
            info!(delay_ms, ?handler_thread_id, blocking_thread_id = ?thread_id, "debug_block_offload: end");
            return format!(
                "debug_blocking_offload() RETURN - delay={}ms handler_thread_id={:?}, blocking_thread_id={:?}",
                delay_ms, handler_thread_id, thread_id
            );
        }
        Err(e) => {
            return format!(
                "debug_analyzed() RETURN - JoinError:{} delay_ms={}ms on handler_thread_id={:?}",
                e, delay_ms, handler_thread_id
            );
        }
    }
}

// ---------------------------------------------------------------------------
// 3주차: 접수와 조회
// ---------------------------------------------------------------------------

/// POST /jobs {"file": "sample.log", "contains": "ERROR"}
/// 202는 Queued 레코드가 commit된 뒤에만 반환한다 (계획서 §3, §6).
async fn create_job(
    // State(pool): State<MySqlPool>,
    State(manager_handle): State<ManagerHandle>,
    State(JobTimeout(timeout_ms)): State<JobTimeout>,
    State(ShutdownSignal(shutdown)): State<ShutdownSignal>,
    // Json<T>를 바로 받으면 본문이 잘못됐을 때 axum이 text/plain으로 거절한다.
    // Result로 받아서 거절도 우리 ApiError 형식({"error": ...})으로 바꾼다.
    payload: Result<Json<CreateJobRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<JobAccepted>), ApiError> {
    // 저장 경계: insert_queued가 Ok(commit 완료)일 때만 202. sqlx 오류는 From으로 503이 된다.
    // - 503이라도 DB에 없다고 단정할 수 없다: commit은 성공했는데 그 응답만 유실되면 Job은 있다 (8주차).
    // - 503은 DB 다운만 뜻하지 않는다. SQL 오타(1064)도 503으로 보이므로 서버 로그의 원인을 먼저 본다.
    // - 소유: req와 new_job은 .await를 넘어 살아 있으므로 handler Future 상태에 저장된다.
    //   new_job은 req의 문자열을 빌리므로(&str) req보다 오래 살 수 없다. 이 Future는 worker를 옮겨 다니므로 Send다.
    // - 같은 요청을 다시 보내면 새 Job이 생긴다. 재시도와 새 요청을 구분하려면 idempotency key가 필요하다 (후속).
    // 10주차: 문 닫기. 종료 중이면 저장하지 않고 503 shutting_down.
    // - 이 확인과 Manager의 접수 사이에 SIGTERM이 오면 그 Job은 queued로 저장될 수 있다.
    //   그래도 괜찮다: queued는 DB에 남고 다음 시작 때 실행된다 (종료 정책 2번).
    if shutdown.is_cancelled() {
        return Err(ApiError::ShuttingDown);
    }

    let req = match payload {
        Ok(Json(req)) => req,
        Err(rejection) => {
            warn!(%rejection, "create_job: invalid JSON");
            return Err(ApiError::InvalidJson);
        }
    };

    req.validate()?;
    // req.validate_v3()?;

    // 3~4주차: handler가 직접 insert_queued → commit → manager.notify_queued(id) (try_send 힌트)
    //   관찰: 통지 없음 909ms → 통지 9ms (접수 → 시작).
    // 5주차: 접수를 Manager에게 맡긴다. Q(대기 수)를 Manager 한 곳에서만 세서 동시 요청이 Q를 넘기지 못하게 한다.
    // TODO(5주차-4): 구현하세요.
    // - manager::AdmitRequest를 만든다. req.file, req.contains를 move한다(clone 불필요: req는 여기서 더 쓰지 않는다).
    //   timeout_ms는 DEFAULT_JOB_TIMEOUT_MS.
    // - let ret_job = manager.admit(admit_req).await?;  (AdmitError → ApiError는 error.rs의 From이 한다)
    // - 이제 이 handler는 DB를 직접 쓰지 않는다. State(pool)과 NewJob import를 정리한다.
    // - 질문: 202는 여전히 "commit된 뒤에만"인가? 그 보장은 이제 누가 하나?
    // let ret_job: JobId = todo!("5주차-4: manager.admit(AdmitRequest {{ … }}).await?");
    let admit_req = AdmitRequest {
        input_key: req.file,
        contains: req.contains,
        timeout_ms, // 7주차: JOB_TIMEOUT_MS (기본 DEFAULT_JOB_TIMEOUT_MS)
    };
    let ret_job: JobId = manager_handle.admit(admit_req).await?;

    Ok((
        StatusCode::ACCEPTED,
        Json(JobAccepted {
            job_id: ret_job.to_external(),
            status: JobStatus::Queued,
        }),
    ))
}

/// GET /jobs/{id}   예: /jobs/job-1
async fn read_job(
    State(pool): State<MySqlPool>,
    Path(id): Path<String>,
) -> Result<Json<JobView>, ApiError> {
    // 형식이 틀린 id는 DB에 가기 전에 400, 형식은 맞지만 없는 id는 DB 조회 후 404.
    // 응답은 DB 스냅샷이다. 메모리가 아니라 DB에서 읽으므로 backend를 재시작해도 같은 결과다 (3-4 실험 1).
    let job_id = match JobId::parse_external(&id) {
        Some(job_id) => job_id,
        None => return Err(ApiError::InvalidJobId),
    };

    // let fetched_job = match repository::get_job(&pool, job_id).await? {
    //     Some(job_row) => job_row,
    //     None => return Err(ApiError::JobNotFound)
    // };
    let fetched_job = repository::get_job(&pool, job_id)
        .await?
        .ok_or(ApiError::JobNotFound)?;

    // 4주차: 성공한 Job만 job_results에 확정 결과가 있다.
    let result_stats = repository::get_result(&pool, job_id).await?;

    let job_view = job_view(fetched_job, result_stats)?;

    Ok(Json(job_view))
}

/// POST /jobs/{id}/cancel — 취소를 요청한다 (6주차).
/// queued면 바로 cancelled로 확정해 시작되지 않게 하고, 실행 중이면 의도(cancel_requested)만 기록한다.
// - Manager를 거치지 않고 DB에 바로 쓴다. 실행 시작(claim)과의 경합은 둘 다 조건부 UPDATE라서 DB가 판정한다.
//   실행 중인 Job을 실제로 멈추는 일(CancellationToken 통지)은 7주차에 Manager 명령으로 추가한다.
// TODO(6주차-4): 구현하세요.
// 1. id 형식 확인 (read_job과 같다): 틀리면 ApiError::InvalidJobId (400)
// 2. repository::request_cancel(&pool, job_id, clock::now_kst()).await?
// 3. CancelOutcome → 응답
//    - Cancelled, AlreadyCancelled → 202 { job_id, status: cancelled, cancel_requested: true }
//    - Requested                   → 202 { job_id, status: running,   cancel_requested: true }
//    - AlreadyFinished(_)          → ApiError::JobAlreadyFinished (409)
//    - NotFound                    → ApiError::JobNotFound (404)
// 질문:
// - 실행 중인 Job에 202를 주지만 Job은 계속 돈다. 202가 약속하는 것은 무엇이고, 약속하지 않는 것은 무엇인가?
//   (5주차 POST /jobs의 202와 비교)
// - 이미 cancelled인 Job에 다시 요청하면 202인 이유는? (멱등: 응답을 잃은 클라이언트의 재시도)
// TODO(7주차-4): 실행 중 취소를 Manager에게 알린다.
// - Requested → manager.notify_cancel(job_id) 뒤 202 { status: cancelling, cancel_requested: true }
//   (request_cancel 2단계가 이제 running → cancelling이다. 응답의 status도 DB와 맞춘다)
// - Cancelled(대기 중 확정)에도 알려야 하나? (Manager가 들고 있는 토큰이 있나?)
// 질문:
// - DB 기록(request_cancel) 전에 notify_cancel을 보내면? Manager가 먼저 토큰을 취소하고 Job task가
//   finish_stopped를 부르는데, 그때 DB의 status는? (running이어도 WHERE가 맞으니 cancelled로 확정된다.
//   그래도 "DB 먼저, 통지는 나중"을 지키는 이유는? 통지가 유실되면 무엇이 남나)
// - notify_cancel이 실패(채널 가득)해도 202인 이유는?
async fn cancel_job(
    State(pool): State<MySqlPool>,
    State(manager): State<ManagerHandle>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<CancelAccepted>), ApiError> {
    // todo!("6주차-4: request_cancel → CancelOutcome별 202/404/409")
    // let job_id = match JobId::parse_external(&id) {
    //     Some(job_id) => job_id,
    //     None => return Err(ApiError::InvalidJobId),
    // };
    let Some(job_id) = JobId::parse_external(&id) else {
        return Err(ApiError::InvalidJobId);
    };
    
    // let _ = &manager; 
    // TODO(7주차-4): Requested일 때 manager.notify_cancel(job_id)
    match request_cancel(&pool, job_id, clock::now_kst()).await {
        Ok(CancelOutcome::Cancelled) | Ok(CancelOutcome::AlreadyCancelled) => {
            return Ok((
                StatusCode::ACCEPTED, 
                Json(CancelAccepted { 
                    job_id: id, status: JobStatus::Cancelled, cancel_requested: true 
                })))
        },
        Ok(CancelOutcome::Requested) => {
            manager.notify_cancel(job_id);
            return Ok((
                StatusCode::ACCEPTED, 
                Json(CancelAccepted { 
                    // job_id: id, status: JobStatus::Running, cancel_requested: true 
                    job_id: id, status: JobStatus::Cancelling, cancel_requested: true 
                })))
        },
        Ok(CancelOutcome::AlreadyFinished(_)) => {
            return Err(ApiError::JobAlreadyFinished)
        },
        Ok(CancelOutcome::NotFound) => {
            return Err(ApiError::JobNotFound)
        },
        Ok(CancelOutcome::Unexpected(status)) => {
            error!(%status, job_id = %id, "cancel_job: unexpected status");
            return Err(ApiError::CorruptRow);
        },
        Err(e) => {
            return Err(ApiError::from(e))
        }
    }
}

/// DB 행 → 응답 본문. status 문자열이 모르는 값이면 CorruptRow(500).
fn job_view(row: JobRow, result: Option<Stats>) -> Result<JobView, ApiError> {
    let status = JobStatus::parse(&row.status).ok_or(ApiError::CorruptRow)?;
    Ok(JobView {
        job_id: JobId(row.id).to_external(),
        status,
        file: row.input_key,
        contains: row.contains,
        progress: Stats {
            bytes_read: row.bytes_read,
            lines_scanned: row.lines_scanned,
            matching_lines: row.matching_lines,
        },
        created_at: with_kst_offset(row.created_at),
        started_at: row.started_at.map(with_kst_offset),
        finished_at: row.finished_at.map(with_kst_offset),
        updated_at: with_kst_offset(row.updated_at),
        cancel_requested: row.cancel_requested,
        error_code: row.error_code,
        result,
    })
}
