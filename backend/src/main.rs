mod analyzer;
mod api;
mod clock;
mod error;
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

    let app = api::router(api::AppState { pool, input_dir });

    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    println!("Listening on {}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
