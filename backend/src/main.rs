mod analyzer;
mod api;
mod clock;
mod error;
mod manager;
mod model;
mod probe;
mod repository;
mod telemetry;

use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::signal::unix::{signal, SignalKind};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info, info_span, warn, error};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 8주차: 로그 설정을 가장 먼저 한다. 이보다 앞의 info!는 버려진다 (RUST_LOG, telemetry.rs).
    telemetry::init();

    // DB가 없어도 backend는 시작한다.
    // - connect()는 시작 시점에 연결을 맺어야 성공하므로, MySQL이 멈춘 상태에서 (재)시작하면
    //   main이 Err로 끝나 /health까지 죽었다. compose의 depends_on은 compose가 띄울 때만
    //   순서를 보장할 뿐, cargo watch 재시작이나 `up --no-deps`에서는 막아 주지 않는다.
    // - connect_lazy()는 URL만 검사하고(그래서 async가 아니다) 실제 연결은 첫 acquire()에서 맺는다.
    //   MySQL을 다시 켜면 backend 재시작 없이 다음 acquire()부터 복구된다.
    //
    // max_connections(P): 5주차부터 DB_MAX_CONNECTIONS(기본 4)로 정한다. 3~4주차는 포화 실험용으로 1이었다.
    //   P를 쓰는 곳: Job task의 최종 저장(N개가 동시에 끝날 수 있다) + Manager의 접수·claim + API 조회(GET, /ready).
    //   P <= N이면 Job들이 동시에 끝날 때 저장이 줄을 서고, 그동안 접수·조회도 막힌다 (4주차 남은 질문).
    //   /debug/slow로 포화를 다시 보려면 DB_MAX_CONNECTIONS=1로 둔다.
    // acquire_timeout(DB_ACQUIRE_TIMEOUT_MS, 기본 3초): 기본값 30초에서는 포화 시 요청이 거절되지 않고 쌓였다
    //   (/debug/slow 두 번째 요청: 30초 → 약 18.9초 대기 후 200, 3초 → 3.0초 후 503).
    //   이후 POST /jobs의 "포화 시 즉시 거절" 원칙에 맞춰 짧게 둔다.
    //   첫 연결 수립(handshake)은 20~30ms였으므로 정상 경로에는 충분하다.
    // DB 시각은 KST로 저장한다 (clock.rs). 세션 time_zone도 +09:00으로 맞춰 SQL의 NOW()도 KST가 되게 한다.
    // sqlx 기본값은 +00:00이다. 바꾸면 DateTime<Utc>는 어긋나므로 DB와는 NaiveDateTime만 주고받는다.
    let connect_options: MySqlConnectOptions = std::env::var("DATABASE_URL")?.parse()?;
    let connect_options = connect_options.timezone(Some(clock::KST_SESSION_TIME_ZONE.to_owned()));

    let db_max_connections: u32 = env_or("DB_MAX_CONNECTIONS", 4)?;
    let db_acquire_timeout = Duration::from_millis(env_or("DB_ACQUIRE_TIMEOUT_MS", 3000)?);
    let pool = MySqlPoolOptions::new()
        .max_connections(db_max_connections)
        // .connect(&std::env::var("DATABASE_URL")?)
        // .await?;
        .acquire_timeout(db_acquire_timeout)
        // .connect_lazy(&std::env::var("DATABASE_URL")?)?;
        .connect_lazy_with(connect_options);

    // 입력 로그 디렉터리. compose가 ./backend/fixtures를 read-only로 mount한 경로를 넘겨준다.
    let input_dir = std::path::PathBuf::from(std::env::var("INPUT_DIR")?);

    // 4주차: Job Manager. 서버가 살아 있는 동안 도는 Tokio task 하나다.
    let manager_config = manager::ManagerConfig {
        max_running: env_or("MAX_RUNNING_JOBS", 2)?,
        max_queued: env_or("MAX_QUEUED_JOBS", 8)?,
        admit_channel_capacity: env_or("ADMIT_CHANNEL_CAPACITY", 16)?,
        poll_interval: Duration::from_secs(1),
        // 6주차: 실행 중 진행량 저장 간격. N개 Job이 각각 이 간격마다 연결 하나를 잠깐 빌린다 (P와 함께 본다).
        checkpoint_interval: Duration::from_millis(env_or("JOB_CHECKPOINT_INTERVAL_MS", 1000)?),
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
        // 8주차: DB 장애. 실험 B(DB가 1초 뒤 복구)를 살리는 정도의 짧은 예산. 그동안 Job은 실행 자리(N)를 차지한다.
        finish_retry: Duration::from_millis(env_or("JOB_FINISH_RETRY_MS", 10_000)?),
        // checkpoint는 "마지막 값"이라 놓쳐도 다음 tick이 있다. 분석을 오래 붙잡지 않게 짧게.
        checkpoint_timeout: Duration::from_millis(env_or("JOB_CHECKPOINT_TIMEOUT_MS", 500)?),
        // Manager 루프의 DB 한 번(claim, list_cancelling, 접수 commit). acquire_timeout(3초)보다 짧아야 의미가 있다.
        db_op_timeout: Duration::from_millis(env_or("DB_OP_TIMEOUT_MS", 1000)?),
        debug_commit_delay: Duration::from_millis(env_or("JOB_DEBUG_COMMIT_DELAY_MS", 0)?),
        // 10주차: SIGTERM 뒤 실행 중인 Job이 스스로 끝나기를 기다리는 시간. 넘기면 failed(shutdown)으로 멈춘다.
        shutdown_grace: Duration::from_millis(env_or("SHUTDOWN_GRACE_MS", 5_000)?),
    };
    
    info!(
        n_max_running = manager_config.max_running,
        q_max_queued = manager_config.max_queued,
        c_admit_channel = manager_config.admit_channel_capacity,
        p_db_pool = db_max_connections,
        acquire_timeout = ?db_acquire_timeout,
        "limits"
    );
    
    // 10주차: main이 Manager를 기다리는 최대 시간 = 유예 + 멈춘 Job의 최종 저장 재시도 예산 + 여유 1초.
    //   compose의 stop_grace_period(20s)는 이것(기본 16초)보다 길어야 SIGKILL 전에 끝난다.
    let shutdown_wait = manager_config.shutdown_grace + manager_config.finish_retry + Duration::from_secs(1);

    // 10주차: 종료 시작 스위치. SIGTERM을 받으면 main이 cancel하고, handler(503)와 Manager가 듣는다.
    let shutdown = CancellationToken::new();
    
    // 10/1-1. signal 등록을 가장 먼저. 이 줄 전에 온 SIGTERM은 여전히 프로세스를 바로 끝낸다.
    let mut term = signal(SignalKind::terminate())?;

    let (job_manager, manager_handle) = manager::new(manager_config, pool.clone(), shutdown.clone());
    // JoinHandle을 버리면 task는 detach되어 계속 돈다. Manager는 서버와 수명이 같으므로 괜찮다 (10주차에 종료 연결).
    // 8주차: Manager 루프의 로그는 manager span 안에서 찍힌다.
    
    // 10/1-2. Manager를 띄우고 JoinHandle을 "보관"한다 (5번에서 끝났는지 확인하려고).
    let manager_task = tokio::spawn(job_manager.run().instrument(info_span!("manager")));

    let app = api::router(api::AppState {
        // 10주차: 끝에서 pool.close()를 부르려고 main에도 하나 남긴다 (MySqlPool의 clone은 같은 pool을 가리킨다).
        pool: pool.clone(),
        input_dir,
        manager_handle,
        // 7주차: 실행 예산. 실험에서는 짧게 (예: 3000) 해서 timed_out을 본다.
        job_timeout_ms: env_or("JOB_TIMEOUT_MS", model::DEFAULT_JOB_TIMEOUT_MS)?,
        shutdown: shutdown.clone(),
    });

    // TODO(10주차-1): 정상 종료 흐름. 지금은 SIGTERM을 등록하지 않아 OS가 바로 끝낸다 (job-982, signal-lab TODO 1).
    // signal-lab에서 한 것을 순서대로 옮긴다. 위의 tokio::spawn(job_manager.run()...)도 이 순서에 맞춰 옮긴다.
    //
    // 1. 신호 등록은 가능한 일찍 (bind 전에). 등록 전에 온 SIGTERM은 여전히 프로세스를 바로 끝낸다.
    //      use tokio::signal::unix::{signal, SignalKind};
    //      let mut term = signal(SignalKind::terminate())?;
    // 2. Manager의 JoinHandle을 버리지 않고 보관한다 (확인용).
    //      let manager_task = tokio::spawn(job_manager.run().instrument(info_span!("manager")));
    // 3. 서버도 task로 띄운다. 서버를 멈추는 스위치는 따로 둔다 (server_stop).
    //      let server_stop = CancellationToken::new();
    //      let stop_clone = server_stop.clone();
    //      let server = axum::serve(listener, app).with_graceful_shutdown(async move { stop_clone.cancelled().await });
    //      let server_task = tokio::spawn(async move { server.await });
    // 4. SIGTERM을 기다렸다가 문을 닫는다: term.recv().await; → info! → shutdown.cancel();
    //    (create_job·ready는 503, Manager는 claim을 멈추고 유예를 시작한다 — 10주차-2)
    // 5. Manager가 끝나기를 기다리되 최대 shutdown_wait까지 (signal-lab TODO 5의 timeout(N, join)):
    //      tokio::time::timeout(shutdown_wait, manager_task).await
    //        Ok(Ok(()))  → info!("manager finished")
    //        Ok(Err(e))  → error!(error = %e, "manager task failed")   (Manager panic — 코드 메모의 "Manager 감시")
    //        Err(_)      → warn!(?shutdown_wait, "manager did not finish in time, exiting anyway")  (남은 Job은 9주차 복구가)
    // 6. 이제 서버를 멈춘다: server_stop.cancel(); 그리고 server_task를 await (처리 중인 요청이 끝나면 돌아온다)
    // 7. pool.close().await; info!("bye"); Ok(())
    //
    // 질문 (실험에서 확인): 서버를 4번(shutdown)에서 바로 멈추지 않고 6번까지 살려 두는 이유는?
    //   (힌트: with_graceful_shutdown이 시작되면 새 연결을 받지 않는다. 그러면 503은 누가 받나?)
    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    info!(addr = %listener.local_addr()?, "listening");
    // --axum::serve(listener, app).await?;

    // 10/1-3. 서버를 task로. 서버를 멈추는 스위치(server_stop)는 따로 둔다.
    let server_stop = CancellationToken::new();
    let stop_clone = server_stop.clone();
    let server = axum::serve(listener, app)
        .with_graceful_shutdown(async move { 
            stop_clone.cancelled().await 
        });
    let server_task = tokio::spawn(async move { 
        server.await 
    }); 

    // TODO(10주차-1): 종료 시 pool.close().await; info!("bye"); Ok(())
    // 10/1-4. 이제 main은 비어 있다 → 신호를 기다린다. 받으면 문을 닫는다.
    term.recv().await;
    info!("SIGTERM received, shutting down");
    shutdown.cancel();

    // 10/1-5. Manager가 끝나기를 기다리되 최대 shutdown_wait까지 (signal-lab TODO 5의 timeout(N, join)).
    match tokio::time::timeout(shutdown_wait, manager_task).await {
        Ok(Ok(())) => info!("manager finished"),
        Ok(Err(e)) => error!(error = %e, "manager task failed"),
        Err(_) => warn!(?shutdown_wait, "manager did not finish in time, exiting anyway"),
    }

    // 10/1-6. 이제 서버를 멈춘다. 처리 중인 요청이 끝나면 돌아온다.
    server_stop.cancel();
    if let Err(e) = server_task.await {
        error!(error = %e, "server task failed");
    }

    // 10/1-7. pool.close().await; info!("bye"); Ok(())
    pool.close().await;
    info!("bye");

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
