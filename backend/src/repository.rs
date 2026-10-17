// jobs 테이블 SQL (계획서 §14 repository.rs).
//
// - 런타임 쿼리(sqlx::query, query_as)를 쓴다. SQL 오타는 실행해야 드러나므로 3-4에서 직접 호출해 확인한다.
// - 시각은 KST NaiveDateTime으로 넣고 읽는다 (clock.rs). NaiveDateTime는 DB와 주고받지 않는다.

use chrono::NaiveDateTime;
use sqlx::{MySqlPool,};

use crate::probe::Probe;
use crate::model::{JobId, JobStatus};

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
    // - begin: pool에서 연결을 빌리고 BEGIN. pool이 꽉 차면 여기서 acquire_timeout(3초)까지 기다린다.
    //   begin ~ commit 동안 연결은 tx가 소유하므로 pool은 그 연결을 다른 요청에 주지 못한다.
    // - ?는 컬럼 순서대로 bind와 짝지어진다. 타입이 같으면 순서가 틀려도 오류 없이 다른 컬럼에 들어간다.
    // - last_insert_id는 같은 연결에서 만든 AUTO_INCREMENT 값이라 다른 요청과 섞이지 않는다.
    // - commit(self)는 tx를 소비한다: commit한 transaction은 다시 쓸 수 없다 (2주차 finish(self)와 같은 패턴).
    //   commit 전에 ?로 빠져나가면 tx가 drop되며 rollback되고 연결은 pool로 돌아간다.
    // - AUTO_INCREMENT는 rollback돼도 되돌리지 않으므로 id에 빈 번호가 생길 수 있다.
    // 관찰(3주차, pool 크기 1): 정상 begin 3ms / insert 16ms / commit 6ms (모두 소켓 응답 대기, I/O driver가 깨움).
    //   pool 포화 중에는 begin만 3,005ms 뒤 PoolTimedOut이고 insert·commit은 실행되지 않았다.
    // let mut tx = pool.begin().await?;
    let mut tx = Probe::new("tx.begin", pool.begin()).await?;
    let sql_result = Probe::new(
        "tx.insert",
        sqlx::query("INSERT INTO jobs (input_key, contains, status, created_at, timeout_ms, updated_at) \
                                 VALUES (?, ?, ?, ?, ?, ?)")
        .bind(job.input_key)
        .bind(job.contains)
        .bind(JobStatus::Queued.as_str())
        .bind(job.now) //- created_at
        .bind(job.timeout_ms)
        .bind(job.now)  //- updated_at
        .execute(&mut *tx))
        .await?;
    Probe::new("tx.commit", tx.commit()).await?;
    

    Ok(JobId(sql_result.last_insert_id()))
}

/// id로 한 행을 읽는다. 없으면 Ok(None).
pub async fn get_job(pool: &MySqlPool, id: JobId) -> Result<Option<JobRow>, sqlx::Error> {
    // - FromRow는 컬럼 "이름"으로 필드와 짝짓는다. JobRow의 필드가 SELECT에 하나라도 없으면 실행 시 ColumnNotFound.
    // - SELECT *보다 컬럼을 명시한다. 나중에 컬럼이 추가돼도 JobRow와 어긋나지 않는다.
    // - 읽기 하나뿐이라 transaction은 필요 없다. fetch_optional은 행이 없으면 Ok(None) (fetch_one은 오류).
    let result = sqlx::query_as::<_, JobRow>(
        "SELECT id, input_key, contains, status, version, created_at, started_at, finished_at, \
                    owner_id, cancel_requested, timeout_ms, error_code, bytes_read, lines_scanned, \
                    matching_lines, updated_at \
             FROM jobs \
             WHERE id = ? ")
             .bind(id.0)
             .fetch_optional(pool)
             .await?;

    Ok(result)
}
