// HTTP Router와 handler.

use axum::{
    extract::{rejection::JsonRejection, FromRef, Path, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use sqlx::MySqlPool;
use std::{path::PathBuf, rc::Rc, time::Instant};
use std::time::Duration;

use crate::analyzer::{self, AnalyzeFileError, AnalyzeOptions, Stats};
use crate::probe::Probe;
use crate::clock::with_kst_offset;
use crate::error::ApiError;
use crate::model::{CreateJobRequest, JobAccepted, JobId, JobStatus, JobView};
use crate::repository::{self, JobRow};

/// handler들이 공유하는 상태. Router에 한 번 넣으면 요청마다 clone되어 전달된다.
#[derive(Clone)]
pub struct AppState {
    pub pool: MySqlPool,
    /// 입력 로그 디렉터리 (INPUT_DIR, compose: ./backend/fixtures → /data/input read-only)
    pub input_dir: PathBuf,
}

// 기존 handler는 State<MySqlPool>을 그대로 쓸 수 있다. axum이 AppState에서 pool만 꺼내 준다.
impl FromRef<AppState> for MySqlPool {
    fn from_ref(state: &AppState) -> Self {
        state.pool.clone()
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
        .with_state(state)
}

async fn check_db(pool: &MySqlPool) -> Result<(), sqlx::Error> {
    // 기존 동기 진단 코드라고 가정 한다.
    let label = Rc::new(String::from("rediness"));
    // Rc는 !Send라서 .await 지점을 넘어 살아 있으면 Future 전체가 !Send가 된다.
    // await 전에 Rc를 소비해 Send인 String으로 바꿔 둔다(같은 이름으로 shadowing).
    let label: String = Rc::unwrap_or_clone(label);
    let sql = format!("/* probe:{} */ SELECT 1", label);

    let mut conn = Probe::new(
        "ready.acquire", 
        pool.acquire()
    ).await?;
    
    Probe::new(
        "ready.query", 
        sqlx::query(&sql).execute(&mut *conn),
    )
    .await?;

    println!("check finished: {}", label);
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
async fn ready(State(pool): State<MySqlPool>) -> StatusCode {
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
    let mut conn = 
        match Probe::new("db.acquire", pool.acquire()).await {
            Ok(conn) => conn,
            Err(_) => return StatusCode::SERVICE_UNAVAILABLE,
        };
    let connected = Instant::now();
    let connected_ts = connected.duration_since(start).as_micros();
    println!("slow: connection acquired - connected = {connected_ts}u_secs");

    // MySql 서버에서 느린 쿼리를 재현한다.
    let result = Probe::new(
            "db.query",
            sqlx::query("SELECT SLEEP(10)").execute(&mut *conn),
        )
        .await;
    let finished = Instant::now();
    let finished_ts = finished.duration_since(connected).as_millis();
    println!("slow: query finished - connected_ts={connected_ts}us, finished={finished_ts}ms");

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
    println!("debug_analyze() BEGIN - file={} thread={:?}", query.file, std::thread::current().id());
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
    options.chunk_bytes = query.chunk_bytes.unwrap_or( analyzer::DEFAULT_CHUNK_BYTES);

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
    let anal_result = analyzer::analyze_file(&input_path, &query.contains, options)
        .await
        .map_err(|e| error_response(&e))?;

    println!("debug_analyze() END - file={} thread={:?}", query.file, std::thread::current().id());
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
    println!("debug_block() BEGIN - delay_ms={} thread={:?}", &query.ms, std::thread::current().id());
    std::thread::sleep(Duration::from_millis(query.ms));  //-- 나쁜 예: worker를 막음
    //-- [**] async로 시간을 잡아 먹지 않는다. 그러나, 여기 이 예제는 나쁜 예제를 보여주기 위해 아래 코드는 사용하지 않는다.
    // -- tokio::time::sleep(Duration::from_millis(query.ms)).await; //-- 비교: Pending으로 worker를 놓아 줌
    println!("debug_block() END - delay_ms={} thread={:?}", query.ms, std::thread::current().id());
    format!("debug_block() RETURN - delay_ms={} on thread={:?}", query.ms, std::thread::current().id())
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
    println!("debug_blocking_offload() BEGIN - delay={}ms handler_thread_id={:?}", delay_ms, handler_thread_id);
    let result = tokio::task::spawn_blocking(move || {
        std::thread::sleep(Duration::from_millis(delay_ms));
        std::thread::current().id()
    }).await;
    
    let handler_thread_id = std::thread::current().id();
    match result {
        Ok(thread_id) => {
            println!("debug_blocking_offload() END - delay={}ms handler_thread_id={:?}, blocking_thread_id={:?}", 
                delay_ms, handler_thread_id, thread_id);
            return format!("debug_blocking_offload() RETURN - delay={}ms handler_thread_id={:?}, blocking_thread_id={:?}", 
                delay_ms, handler_thread_id, thread_id);
        }
        Err(e) => {
            return format!("debug_analyzed() RETURN - JoinError:{} delay_ms={}ms on handler_thread_id={:?}", 
                e, delay_ms, handler_thread_id);
        }
    }
}

// ---------------------------------------------------------------------------
// 3주차: 접수와 조회
// ---------------------------------------------------------------------------

/// POST /jobs {"file": "sample.log", "contains": "ERROR"}
/// 202는 Queued 레코드가 commit된 뒤에만 반환한다 (계획서 §3, §6).
async fn create_job(
    State(pool): State<MySqlPool>,
    // Json<T>를 바로 받으면 본문이 잘못됐을 때 axum이 text/plain으로 거절한다.
    // Result로 받아서 거절도 우리 ApiError 형식({"error": ...})으로 바꾼다.
    payload: Result<Json<CreateJobRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<JobAccepted>), ApiError> {
    // TODO:
    // 1. payload가 Err면 ApiError::InvalidJson. (rejection 내용은 println!으로 서버 로그에만 남겨도 좋다)
    // 2. req.validate()?
    // 3. repository::NewJob을 만든다.
    //    - input_key: 요청의 file 그대로 (검증된 상대 경로. 실제 경로로 바꾸는 것은 실행할 때)
    //    - timeout_ms: crate::model::DEFAULT_JOB_TIMEOUT_MS
    //    - now: crate::clock::now_kst()   (KST. Utc::now()나 Local::now()를 쓰지 않는다)
    // 4. let id = repository::insert_queued(&pool, &new_job).await?;   // From<sqlx::Error> → 503
    // 5. Ok((StatusCode::ACCEPTED, Json(JobAccepted { job_id: id.to_external(), status: JobStatus::Queued })))
    //
    // 생각해 볼 것:
    // - 4번이 Err면 클라이언트는 503을 받는다. 그런데 INSERT와 commit은 서버에서 성공했고
    //   그 응답만 네트워크에서 사라졌다면? DB에는 Job이 있는데 클라이언트는 실패로 안다. (8주차 주제)
    // - 4번을 기다리는 동안 이 요청의 데이터(req, new_job)는 누가 소유하고 있나?
    let _ = (pool, payload);
    todo!("create_job")
}

/// GET /jobs/{id}   예: /jobs/job-1
async fn read_job(
    State(pool): State<MySqlPool>,
    Path(id): Path<String>,
) -> Result<Json<JobView>, ApiError> {
    // TODO:
    // 1. JobId::parse_external(&id) → None이면 ApiError::InvalidJobId
    // 2. repository::get_job(&pool, job_id).await? → None이면 ApiError::JobNotFound
    // 3. job_view(row)로 응답 본문을 만든다.
    let _ = (pool, id);
    todo!("read_job")
}

/// DB 행 → 응답 본문. status 문자열이 모르는 값이면 CorruptRow(500).
fn job_view(row: JobRow) -> Result<JobView, ApiError> {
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
    })
}
