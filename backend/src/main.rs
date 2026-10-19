mod analyzer;
mod api;
mod clock;
mod error;
mod manager;
mod model;
mod probe;
mod repository;

use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use std::time::Duration;
use tokio::net::TcpListener;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // DB가 없어도 backend는 시작한다.
    // - connect()는 시작 시점에 연결을 맺어야 성공하므로, MySQL이 멈춘 상태에서 (재)시작하면
    //   main이 Err로 끝나 /health까지 죽었다. compose의 depends_on은 compose가 띄울 때만
    //   순서를 보장할 뿐, cargo watch 재시작이나 `up --no-deps`에서는 막아 주지 않는다.
    // - connect_lazy()는 URL만 검사하고(그래서 async가 아니다) 실제 연결은 첫 acquire()에서 맺는다.
    //   MySQL을 다시 켜면 backend 재시작 없이 다음 acquire()부터 복구된다.
    //
    // max_connections(1): /debug/slow로 풀 포화를 재현하기 위한 실험값이다.
    // acquire_timeout(3s): 기본값 30초에서는 포화 시 요청이 거절되지 않고 쌓였다
    //   (/debug/slow 두 번째 요청: 30초 → 약 18.9초 대기 후 200, 3초 → 3.0초 후 503).
    //   이후 POST /jobs의 "포화 시 즉시 거절" 원칙에 맞춰 짧게 둔다.
    //   첫 연결 수립(handshake)은 20~30ms였으므로 정상 경로에는 충분하다.
    // DB 시각은 KST로 저장한다 (clock.rs). 세션 time_zone도 +09:00으로 맞춰 SQL의 NOW()도 KST가 되게 한다.
    // sqlx 기본값은 +00:00이다. 바꾸면 DateTime<Utc>는 어긋나므로 DB와는 NaiveDateTime만 주고받는다.
    let connect_options: MySqlConnectOptions = std::env::var("DATABASE_URL")?.parse()?;
    let connect_options = connect_options.timezone(Some(clock::KST_SESSION_TIME_ZONE.to_owned()));

    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        // .connect(&std::env::var("DATABASE_URL")?)
        // .await?;
        .acquire_timeout(Duration::from_secs(3))
        // .connect_lazy(&std::env::var("DATABASE_URL")?)?;
        .connect_lazy_with(connect_options);

    // 입력 로그 디렉터리. compose가 ./backend/fixtures를 read-only로 mount한 경로를 넘겨준다.
    let input_dir = std::path::PathBuf::from(std::env::var("INPUT_DIR")?);

    // 4주차: Job Manager. 서버가 살아 있는 동안 도는 Tokio task 하나다.
    let manager_config = manager::ManagerConfig {
        max_running: env_or("MAX_RUNNING_JOBS", 2)?,
        poll_interval: Duration::from_secs(1),
        // Docker는 컨테이너마다 hostname을 붙인다. 9주차 복구에서 "누가 실행하던 Job인가"를 구분한다.
        owner_id: std::env::var("HOSTNAME").unwrap_or_else(|_| "local".to_owned()),
        input_dir: input_dir.clone(),
        analyze_options: analyzer::AnalyzeOptions {
            chunk_bytes: env_or("JOB_CHUNK_BYTES", analyzer::DEFAULT_CHUNK_BYTES)?,
            chunk_delay: Duration::from_millis(env_or("JOB_CHUNK_DELAY_MS", 0)?),
            ..Default::default()
        },
        debug_panic_pattern: std::env::var("JOB_DEBUG_PANIC_PATTERN")
            .ok()
            .filter(|p| !p.is_empty()),
    };
    let (job_manager, manager_handle) = manager::new(manager_config, pool.clone());
    // JoinHandle을 버리면 task는 detach되어 계속 돈다. Manager는 서버와 수명이 같으므로 괜찮다 (10주차에 종료 연결).
    tokio::spawn(job_manager.run());

    let app = api::router(api::AppState {
        pool,
        input_dir,
        manager: manager_handle,
    });

    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    println!("Listening on {}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}

/// 환경 변수를 읽어 파싱한다. 없거나 비어 있으면 기본값, 형식이 틀리면 시작 시 오류로 끝낸다.
fn env_or<T>(name: &str, default: T) -> Result<T, Box<dyn std::error::Error>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    match std::env::var(name) {
        Ok(v) if !v.trim().is_empty() => v
            .trim()
            .parse()
            .map_err(|e| format!("{name}={v:?}: {e}").into()),
        _ => Ok(default),
    }
}
