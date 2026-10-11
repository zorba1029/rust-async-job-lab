mod api;
mod probe;

use sqlx::mysql::MySqlPoolOptions;
use tokio::net::TcpListener;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // TODO(1주차 마무리): DB가 없어도 backend가 시작하게 한다.
    //
    // 현재 connect()는 시작 시점에 연결을 하나 맺어야 성공한다. 그래서 MySQL이 멈춘 상태에서
    // backend가 (재)시작하면 main이 Err로 끝나고 /health까지 응답하지 않는다.
    // cargo watch는 파일을 저장할 때마다 프로세스를 재시작하므로 이 상황이 쉽게 생긴다.
    //
    // 1. 먼저 문제를 재현한다.
    //      docker compose stop mysql
    //      (이 파일을 아무 변경 없이 저장해 cargo watch가 재시작하게 한다)
    //      docker compose logs -f backend   → 무엇이 출력되나?
    //      curl -i localhost:3000/health    → 응답이 오나?
    // 2. connect(...).await? 대신 connect_lazy(...)?를 쓴다.
    //    - connect_lazy는 async가 아니다. 무엇을 검사하고, 언제 실제 연결을 맺을까?
    // 3. acquire_timeout을 명시한다. (기본값은 30초)
    //    - /ready는 자체 200ms 제한이 있지만 /debug/slow나 이후의 POST /jobs는 그렇지 않다.
    //      DB가 죽었을 때 요청이 30초씩 매달려 있어도 될까? 몇 초가 적당할까?
    // 4. 다시 1번을 실행해 /health 200, /ready 503을 확인하고,
    //    docker compose start mysql 후 /ready가 200으로 돌아오는지 확인한다.
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        // .connect(&std::env::var("DATABASE_URL")?)
        // .await?;
        .connect_lazy(&std::env::var("DATABASE_URL")?)?;

    let app = api::router(pool);

    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    println!("Listening on {}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
