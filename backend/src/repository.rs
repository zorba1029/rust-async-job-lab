// jobs 테이블 SQL (계획서 §14 repository.rs).
//
// - 런타임 쿼리(sqlx::query, query_as)를 쓴다. SQL 오타는 실행해야 드러나므로 3-4에서 직접 호출해 확인한다.
// - 시각은 KST NaiveDateTime으로 넣고 읽는다 (clock.rs). NaiveDateTime는 DB와 주고받지 않는다.

use chrono::NaiveDateTime;
use sqlx::MySqlPool;

use crate::model::JobId;

/// jobs 한 행. 컬럼 이름과 필드 이름이 같아야 FromRow가 맞춰 준다.
/// 타입 대응: BIGINT UNSIGNED → u64, INT UNSIGNED → u32, TINYINT(1) → bool, DATETIME(3) → NaiveDateTime (값은 KST)
#[derive(Debug, sqlx::FromRow)]
pub struct JobRow {
    pub id: u64,
    pub input_key: String,
    pub contains: String,
    pub status: String,
    #[allow(dead_code)] // 4주차 조건부 UPDATE에서 쓴다
    pub version: u32,
    pub created_at: NaiveDateTime,
    pub started_at: Option<NaiveDateTime>,
    pub finished_at: Option<NaiveDateTime>,
    #[allow(dead_code)] // 4주차 실행 주체에서 쓴다
    pub owner_id: Option<String>,
    pub cancel_requested: bool,
    #[allow(dead_code)] // 7주차 실행 timeout에서 쓴다
    pub timeout_ms: u32,
    pub error_code: Option<String>,
    pub bytes_read: u64,
    pub lines_scanned: u64,
    pub matching_lines: u64,
    pub updated_at: NaiveDateTime,
}

/// 접수할 Job. 검증은 이미 끝난 값이다.
pub struct NewJob<'a> {
    pub input_key: &'a str,
    pub contains: &'a str,
    pub timeout_ms: u32,
    /// 접수 시각 (created_at, updated_at). clock::now_kst()로 정한다.
    pub now: NaiveDateTime,
}

/// Queued 레코드를 넣고 commit한다. Ok를 반환했다면 commit까지 끝난 것이다.
pub async fn insert_queued(pool: &MySqlPool, job: &NewJob<'_>) -> Result<JobId, sqlx::Error> {
    // TODO:
    // 1. let mut tx = pool.begin().await?;           // 연결 확보 + BEGIN
    // 2. INSERT INTO jobs (input_key, contains, status, created_at, timeout_ms, updated_at)
    //    VALUES (?, ?, 'queued', ?, ?, ?)
    //    - 값은 문자열로 이어 붙이지 말고 .bind(...)로 넘긴다.
    //    - 실행: sqlx::query(...).bind(...).execute(&mut *tx).await?
    //    - 상태 문자열은 crate::model::JobStatus::Queued.as_str()를 bind해도 된다.
    // 3. 결과의 last_insert_id()가 새 Job의 id다.
    // 4. tx.commit().await?;                          // 여기서 Ok가 나와야 "저장됐다"
    // 5. Ok(JobId(id))
    //
    // 생각해 볼 것:
    // - commit 전에 ?로 반환하면(INSERT 실패 등) tx는 어떻게 되나? (Transaction이 drop될 때 하는 일)
    // - commit(self)는 tx를 값으로 받는다. 2주차 finish(self)와 같은 이유일까?
    // - 1~4의 await 중 어디에서 pool 대기(acquire_timeout 3초)가 일어날까?
    let _ = (pool, job);
    todo!("insert_queued")
}

/// id로 한 행을 읽는다. 없으면 Ok(None).
pub async fn get_job(pool: &MySqlPool, id: JobId) -> Result<Option<JobRow>, sqlx::Error> {
    // TODO:
    // sqlx::query_as::<_, JobRow>("SELECT ... FROM jobs WHERE id = ?")
    //     .bind(id.0)
    //     .fetch_optional(pool)
    //     .await
    // - SELECT *보다 컬럼을 명시하는 편이 안전하다. 나중에 컬럼이 추가돼도 JobRow와 어긋나지 않는다.
    // - 읽기 하나뿐이라 transaction은 필요 없다. pool이 연결을 빌려 주고 끝나면 돌려받는다.
    let _ = (pool, id);
    todo!("get_job")
}
