use axum::{
    extract::State,
    http::StatusCode,
    routing::get,
    Router,
};
use sqlx::{mysql::MySqlPoolOptions, MySqlPool};
use tokio::net::TcpListener;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Instant,
    rc::Rc,
};

struct Probe<F> {
    label: &'static str,
    inner: Pin<Box<F>>,
    first_poll: Option<Instant>,
    polls: usize,
}

impl<F: Future> Probe<F> {
    fn new(label: &'static str, future: F) -> Self {
        Self {
            label,
            inner: Box::pin(future),
            first_poll: None,
            polls: 0,
        }
    }
}

impl<F: Future> Future for Probe<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.get_mut();
        me.polls += 1;

        let entered = Instant::now();
        let first = *me.first_poll.get_or_insert(entered);

        // TODO:
        // 1. inner를 현재 cx로 정확히 한번 poll한다.
        let poll = me.inner.as_mut().poll(cx);
        // 2. 반환 직후 두 시간구간을 측정한다.
        let exited = Instant::now();
        let total_ms = exited.duration_since(first).as_millis();
        let poll_call_us = exited.duration_since(entered).as_micros();
        // 3. 아래 형식으로 한 줄 출력한다.
        // total_ms: 첫 poll 진입부터 현재까지
        // poll_call_us: 현재 poll 진입부터 현재까지
        //
        // label, polls, Pending/Ready, 두 시간, thread ID를 출력한다.
        println!(
            "label={} polls={} state={} total_ms={} poll_call_us={} thread={:?}",
            me.label,
            me.polls,
            match poll {
                Poll::Ready(_) => "Ready",
                Poll::Pending => "Pending",
            },
            total_ms,
            poll_call_us,
            std::thread::current().id(),
        );
        // 4. 내부 Future가 반환한 Poll값을 그대로 반환한다.
        poll
    }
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

        _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {
            StatusCode::SERVICE_UNAVAILABLE
        }

        result = check_db(&pool) => {
            match result {
                Ok(()) => StatusCode::OK,
                Err(_) => StatusCode::SERVICE_UNAVAILABLE,
            }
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


#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("DATABASE_URL")?)
        .await?;

    let app = Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/debug/slow", get(slow))
        .with_state(pool);

    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    println!("Listening on {}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}