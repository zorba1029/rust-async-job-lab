// migration 전용 실행 파일.
// compose의 migrate 서비스가 MySQL healthcheck 성공 후 한 번 실행하고 종료한다.
// backend는 이 프로세스가 성공(exit 0)한 뒤에만 시작한다.
//
//   docker compose up               # mysql → migrate → backend 순서
//   docker compose run --rm migrate # 새 migration을 추가한 뒤 다시 적용

use std::collections::HashSet;

use sqlx::migrate::{Migrate, Migrator};
use sqlx::mysql::MySqlPoolOptions;

// backend/migrations의 SQL을 컴파일 시점에 바이너리에 포함한다.
// 실행 시 컨테이너에 migrations/ 디렉터리가 없어도 되지만, 새 파일을 추가하면
// 다시 빌드해야 반영된다 (build.rs가 재빌드를 유도한다).
static MIGRATOR: Migrator = sqlx::migrate!();

// migration은 순차 실행이고 짧게 끝나므로 current_thread 런타임으로 충분하다.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("DATABASE_URL")?)
        .await?;

    // 실행 전에 이미 적용된 version을 읽어 두고, 이번 실행에서 새로 적용된 것과 구분해 출력한다.
    // _sqlx_migrations 테이블은 첫 실행에는 없으므로 ensure_migrations_table로 먼저 만든다.
    let already_applied: HashSet<i64> = {
        let mut conn = pool.acquire().await?;
        conn.ensure_migrations_table().await?;
        conn.list_applied_migrations()
            .await?
            .into_iter()
            .map(|m| m.version)
            .collect()
        // 블록이 끝나면서 conn이 drop되어 pool로 돌아간다.
        // max_connections(1)이므로 conn을 쥔 채 run을 호출하면, run의 acquire가
        // 이 연결이 반환되기를 기다리다가 acquire_timeout(기본 30초)으로 실패한다.
    };

    // 적용되지 않은 migration만 version 순서로 실행한다.
    // 이미 적용된 파일의 checksum이 달라졌으면 VersionMismatch로 실패하고,
    // main이 Err를 반환하여 exit code가 0이 아니게 되므로 compose는 backend를 시작하지 않는다.
    MIGRATOR.run(&pool).await?;

    for m in MIGRATOR
        .iter()
        .filter(|m| !m.migration_type.is_down_migration())
    {
        let state = if already_applied.contains(&m.version) {
            "already applied"
        } else {
            "applied"
        };
        println!("migration {:04} {:<20} {}", m.version, m.description, state);
    }

    pool.close().await;
    Ok(())
}
