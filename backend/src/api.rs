// HTTP Router와 handler.

use axum::{
    extract::State,
    http::StatusCode,
    routing::get,
    Router,
};
use sqlx::MySqlPool;
use std::{rc::Rc, time::Instant};

use crate::probe::Probe;

pub fn router(pool: MySqlPool) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/debug/slow", get(slow))
        .with_state(pool)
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
