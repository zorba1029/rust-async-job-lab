// jobs 테이블 SQL (계획서 §14 repository.rs).
//
// - 런타임 쿼리(sqlx::query, query_as)를 쓴다. SQL 오타는 실행해야 드러나므로 3-4에서 직접 호출해 확인한다.
// - 시각은 KST NaiveDateTime으로 넣고 읽는다 (clock.rs). NaiveDateTime는 DB와 주고받지 않는다.

use chrono::NaiveDateTime;
use sqlx::MySqlPool;
use std::time::Duration;

use crate::analyzer::Stats;
use crate::model::{JobId, JobStatus};
use crate::probe::Probe;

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

/// 8주차: insert_queued 실패를 "확실히 저장 안 됨"과 "모름"으로 나눈다.
#[derive(Debug)]
pub enum InsertError {
    /// begin 또는 INSERT에서 실패. COMMIT을 보내지 않았으므로 tx가 drop되며 rollback된다 → 저장되지 않았다.
    /// 클라이언트가 다시 보내도 중복이 생기지 않는다 (503 database_unavailable).
    NotStored(sqlx::Error),
    /// COMMIT을 보냈지만 결과를 받지 못했다 (오류 또는 timeout). DB는 commit했을 수도, 안 했을 수도 있다.
    /// INSERT에서 이미 id를 받았으므로 함께 돌려준다 → 500 commit_unknown + job_id (클라이언트는 GET으로 확인).
    CommitUnknown { job_id: JobId, reason: String },
}

/// Queued 레코드를 넣고 commit한다. Ok를 반환했다면 commit까지 끝난 것이다.
// 8주차:
// - commit_timeout: COMMIT 응답을 기다리는 최대 시간 (DB_OP_TIMEOUT_MS). 이 함수는 Manager 루프 안에서 불린다.
// - debug_commit_delay: 실험용. INSERT 뒤 COMMIT 전에 쉰다 (JOB_DEBUG_COMMIT_DELAY_MS). 이 사이에 mysql을 pause한다.
// TODO(8주차-4): 실패를 InsertError로 나눈다. 지금은 모든 실패를 NotStored로 본다 (= COMMIT 실패도 "저장 안 됨"이라고 거짓말).
// 1. begin, INSERT 실패 → NotStored(e) (지금처럼)
// 2. COMMIT은 tokio::time::timeout(commit_timeout, tx.commit())으로 감싼다.
//    Ok(Ok(())) → Ok(job_id) / Ok(Err(e)) → CommitUnknown { job_id, reason: e.to_string() }
//    Err(Elapsed) → CommitUnknown { job_id, reason: format!("commit timed out after {commit_timeout:?}") }
//    (job_id는 INSERT 결과의 last_insert_id로 COMMIT 전에 만든다)
// 질문:
// - INSERT 오류는 왜 "확실히 안 됨"이고 COMMIT 오류는 왜 "모름"인가? (COMMIT이 DB에 도착했는지, 처리됐는지, 응답만 잃었는지)
// - COMMIT을 timeout으로 drop하면 tx는 어떻게 되나? 연결은? (sqlx: drop된 Transaction은 rollback을 예약한다.
//   그런데 COMMIT이 이미 DB에 도착했다면? 실험으로 확인)
// - 이 함수가 COMMIT을 기다리는 동안 Manager 루프는? commit_timeout이 없다면?
pub async fn insert_queued(
    pool: &MySqlPool,
    job: &NewJob<'_>,
    commit_timeout: Duration,
    debug_commit_delay: Duration,
) -> Result<JobId, InsertError> {
    // - begin: pool에서 연결을 빌리고 BEGIN. pool이 꽉 차면 여기서 acquire_timeout(3초)까지 기다린다.
    //   begin ~ commit 동안 연결은 tx가 소유하므로 pool은 그 연결을 다른 요청에 주지 못한다.
    // - ?는 컬럼 순서대로 bind와 짝지어진다. 타입이 같으면 순서가 틀려도 오류 없이 다른 컬럼에 들어간다.
    // - last_insert_id는 같은 연결에서 만든 AUTO_INCREMENT 값이라 다른 요청과 섞이지 않는다.
    // - commit(self)는 tx를 소비한다: commit한 transaction은 다시 쓸 수 없다 (2주차 finish(self)와 같은 패턴).
    //   commit 전에 ?로 빠져나가면 tx가 drop되며 rollback되고 연결은 pool로 돌아간다.
    // - AUTO_INCREMENT는 rollback돼도 되돌리지 않으므로 id에 빈 번호가 생길 수 있다.
    // 관찰(3주차, pool 크기 1): 정상 begin 3ms / insert 16ms / commit 6ms (모두 소켓 응답 대기, I/O driver가 깨움).
    //   pool 포화 중에는 begin만 3,005ms 뒤 PoolTimedOut이고 insert·commit은 실행되지 않았다.
    // --let mut tx = pool.begin().await?;
    let mut tx = Probe::new("tx.begin", pool.begin())
        .await
        .map_err(InsertError::NotStored)?;
    let sql_result = Probe::new(
            "tx.insert",
            sqlx::query(
                "INSERT INTO jobs (input_key, contains, status, created_at, timeout_ms, updated_at) \
                             VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(job.input_key)
            .bind(job.contains)
            .bind(JobStatus::Queued.as_str())
            .bind(job.now) //- created_at
            .bind(job.timeout_ms)
            .bind(job.now) //- updated_at
            .execute(&mut *tx),
        )
        .await
        .map_err(InsertError::NotStored)?;

    // 8주차 실험용: 여기서 쉬는 동안 `docker compose pause mysql` → COMMIT이 응답 없는 DB로 간다.
    if !debug_commit_delay.is_zero() {
        tracing::info!(delay = ?debug_commit_delay, "insert_queued: debug delay before commit");
        tokio::time::sleep(debug_commit_delay).await;
    }
    
    let job_id = JobId(sql_result.last_insert_id());

    match tokio::time::timeout(commit_timeout, Probe::new("tx.commit", tx.commit())).await {
        Ok(Ok(())) => Ok(job_id),
        Ok(Err(e)) => Err(InsertError::CommitUnknown {
            job_id,
            reason: e.to_string(),
        }),
        Err(_elapsed) => Err(InsertError::CommitUnknown {
            job_id,
            reason: format!("commit timed out after {commit_timeout:?}"),
        }),
    }
}

/// id로 한 행을 읽는다. 없으면 Ok(None).
/// 지금 queued 상태인 Job 수. Manager가 접수할 때 Q와 비교한다 (5주차).
// TODO(5주차-0): 구현하세요.
// - SELECT COUNT(*) FROM jobs WHERE status = ?  (bind: JobStatus::Queued.as_str())
// - query_scalar로 값 하나만 받는다. MySQL의 COUNT(*)는 BIGINT라 Rust 쪽 타입은 i64다 (u64로 바로 받으면 디코딩 오류).
//   음수일 수 없으니 u64로 바꿔 돌려준다.
// - 질문: 이 쿼리는 테이블 전체를 읽나? 0001 migration의 idx_jobs_status_created가 하는 일은?
pub async fn count_queued(pool: &MySqlPool) -> Result<u64, sqlx::Error> {
    // let _ = pool;
    // todo!("5주차-0: SELECT COUNT(*) … WHERE status = 'queued'")
    let result: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE status = ? ")
        .bind(JobStatus::Queued.as_str())
        .fetch_one(pool)
        .await?;
    
    Ok(result as u64)
}

pub async fn get_job(pool: &MySqlPool, id: JobId) -> Result<Option<JobRow>, sqlx::Error> {
    // - FromRow는 컬럼 "이름"으로 필드와 짝짓는다. JobRow의 필드가 SELECT에 하나라도 없으면 실행 시 ColumnNotFound.
    // - SELECT *보다 컬럼을 명시한다. 나중에 컬럼이 추가돼도 JobRow와 어긋나지 않는다.
    // - 읽기 하나뿐이라 transaction은 필요 없다. fetch_optional은 행이 없으면 Ok(None) (fetch_one은 오류).
    let result = sqlx::query_as::<_, JobRow>(
        "SELECT id, input_key, contains, status, version, created_at, started_at, finished_at, \
                    owner_id, cancel_requested, timeout_ms, error_code, bytes_read, lines_scanned, \
                    matching_lines, updated_at \
             FROM jobs \
             WHERE id = ? ",
        )
        .bind(id.0)
        .fetch_optional(pool)
        .await?;

    Ok(result)
}

// ---------------------------------------------------------------------------
// 4주차: 실행 상태 전이와 결과
//
// 모든 상태 변경은 "기대하는 status와 version"을 WHERE에 건 조건부 UPDATE로 한다.
// rows_affected == 0이면 다른 경로(나중의 취소, 복구 등)가 먼저 바꾼 것이므로 이 경로는 물러난다.
// 최종 상태는 한 번만 확정된다 (계획서 §8 불변 조건).
// ---------------------------------------------------------------------------

/// Manager가 Running으로 바꾼 Job. Job task가 소유해서 가져간다 ('static이어야 하므로 &str이 아닌 String).
#[derive(Debug, Clone)]
pub struct ClaimedJob {
    pub id: JobId,
    pub input_key: String,
    pub contains: String,
    /// Running으로 바꾼 뒤의 version. 최종 저장의 WHERE 조건에 쓴다.
    pub version: u32,
    /// 실행 예산 (접수 때 정한 값). 7주차: Job task가 이 시간이 지나면 멈추고 timed_out으로 확정한다.
    pub timeout_ms: u32,
}

/// 가장 오래된 Queued 하나를 Running으로 바꾼다. 없거나 경합에서 졌으면 Ok(None).
// - 1) 가장 오래된 Queued를 읽고(idx_jobs_status_created: status 등호 + created_at 정렬, PK가 포함돼 id 순까지)
//   2) "그 version일 때만" Running으로 바꾼다. 1과 2 사이에 누가 바꿨다면 rows_affected == 0이 되어 물러난다.
//   그래서 SELECT … FOR UPDATE나 transaction 없이도 같은 Job을 두 번 시작하지 않는다 (낙관적 동시성).
// - 돌려주는 version은 UPDATE 뒤의 값(+1)이다. 최종 저장의 WHERE version = ? 조건에 이 값을 쓴다.
// - 관찰: 0 → 1 → 2 (claim, finish). owner_id는 컨테이너 hostname.
pub async fn claim_next_queued(
    pool: &MySqlPool,
    owner_id: &str,
    now: NaiveDateTime,
) -> Result<Option<ClaimedJob>, sqlx::Error> {
    let job_row = sqlx::query_as::<_, (u64, String, String, u32, u32)>(
        "SELECT id, input_key, contains, version, timeout_ms 
             FROM jobs 
             WHERE status = 'queued' 
             ORDER BY created_at, id 
             LIMIT 1 ",
        )
        .fetch_optional(pool)
        .await?;

    let job_tuple = match job_row {
        Some(job_tuple) => job_tuple,
        None => return Ok(None),
    };

    let update_ret = sqlx::query(
        "UPDATE jobs 
             SET status = 'running', version = version + 1, started_at = ?, owner_id = ?, updated_at = ?
             WHERE id = ? 
                AND status = 'queued' 
                AND version = ?"
        )
        .bind(now)
        .bind(owner_id)
        .bind(now)
        .bind(job_tuple.0)
        .bind(job_tuple.3)
        .execute(pool)
        .await?;

    if update_ret.rows_affected() == 0 {
        return Ok(None);
    }

    let claim_job = Some(ClaimedJob {
        id: JobId(job_tuple.0),
        input_key: job_tuple.1,
        contains: job_tuple.2,
        version: job_tuple.3 + 1,
        timeout_ms: job_tuple.4,
    });

    Ok(claim_job)
}

/// 분석 결과를 확정한다: running → succeeded와 job_results INSERT를 한 transaction으로.
// TODO(7주차-0): WHERE의 status = 'running'을 status IN ('running', 'cancelling')으로 바꾼다.
//   취소 요청(cancelling)을 받았어도 분석이 먼저 끝났으면 succeeded가 이긴다 ("먼저 확정된 결과가 남는다").
/// Ok(false)면 이미 다른 경로가 상태를 바꿔서 아무것도 쓰지 않은 것이다.
// - UPDATE와 INSERT가 한 transaction이라 "succeeded"와 "결과 행"은 함께 생기거나 함께 없다.
//   두 쿼리 모두 execute(&mut *tx)여야 한다. execute(pool)이면 다른 연결에서 따로 commit되고,
//   pool 크기 1에서는 tx가 쥔 연결을 자기 자신이 기다려 PoolTimedOut이 된다.
// - UPDATE를 먼저 한다: running이 아니면(누가 먼저 바꿈) 결과를 쓰기 전에 Ok(false)로 물러난다.
//   INSERT를 먼저 하면 그 경우 이미 쓴 결과 행을 되돌려야 한다 (여기서는 tx가 drop되며 rollback).
// - 이 transaction은 분석이 끝난 뒤에만 연다. 분석 내내 열어 두면 그동안 연결을 독점한다 (pool 크기 1이면 /ready도 503).
pub async fn finish_succeeded(
    pool: &MySqlPool,
    job: &ClaimedJob,
    stats: Stats,
    now: NaiveDateTime,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    // let update_ret = sqlx::query(
    //     "UPDATE jobs 
    //          SET status = 'succeeded', version = version + 1, finished_at = ?, updated_at = ?,
    //              bytes_read = ?, lines_scanned = ?, matching_lines = ? 
    //          WHERE id = ? AND status = 'running' AND version = ?",
    //     )
    //     .bind(now)
    //     .bind(now)
    //     .bind(stats.bytes_read)
    //     .bind(stats.lines_scanned)
    //     .bind(stats.matching_lines)
    //     .bind(job.id.0)
    //     .bind(job.version)
    //     .execute(&mut *tx)
    //     .await?;
    let update_ret = sqlx::query(
        "UPDATE jobs 
             SET status = 'succeeded', version = version + 1, finished_at = ?, updated_at = ?,
                 bytes_read = ?, lines_scanned = ?, matching_lines = ? 
             WHERE id = ? 
                AND status IN ('running', 'cancelling') 
                AND version = ?",
        )
        .bind(now)
        .bind(now)
        .bind(stats.bytes_read)
        .bind(stats.lines_scanned)
        .bind(stats.matching_lines)
        .bind(job.id.0)
        .bind(job.version)
        .execute(&mut *tx)
        .await?;

    if update_ret.rows_affected() == 0 {
        return Ok(false);
    }

    let _ = sqlx::query(
        "INSERT INTO job_results (job_id, bytes_read, lines_scanned, matching_lines, created_at) 
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(job.id.0)
        .bind(stats.bytes_read)
        .bind(stats.lines_scanned)
        .bind(stats.matching_lines)
        .bind(now)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;

    Ok(true)
}

/// running → failed. error_code는 기계용 코드 (input_missing, invalid_utf8, task_panicked ...).
// TODO(7주차-0): finish_succeeded와 같이 status IN ('running', 'cancelling')으로.
//   (cancelling 중에 panic하면? Manager의 on_task_done도 이 함수를 쓴다)
// - 문장 하나라 transaction은 필요 없다 (UPDATE 자체가 원자적).
// - Job task(run_job)와 Manager(on_task_done, panic)가 함께 쓴다.
pub async fn finish_failed(
    pool: &MySqlPool,
    job_id: JobId,
    version: u32,
    error_code: &str,
    now: NaiveDateTime,
) -> Result<bool, sqlx::Error> {
    let update_ret = sqlx::query(
        "UPDATE jobs 
             SET status = 'failed', version = version + 1, finished_at = ?, updated_at = ?, error_code = ?
             WHERE id = ? 
                AND status IN ('running', 'cancelling')
                AND version = ?"
        )
        .bind(now)
        .bind(now)
        .bind(error_code)
        .bind(job_id.0)
        .bind(version)
        .execute(pool)
        .await?;

    if update_ret.rows_affected() == 0 {
        return Ok(false);
    }

    Ok(true)
}

/// 확정 결과. 성공한 Job만 행이 있다.
// - tuple로 받는다 (순서로 짝지음). JobRow로 받으면 행이 있을 때만 ColumnNotFound가 나서
//   succeeded Job의 조회만 503이 된다 — 행이 없으면 디코딩하지 않아 정상처럼 보인다.
pub async fn get_result(pool: &MySqlPool, job_id: JobId) -> Result<Option<Stats>, sqlx::Error> {
    let job_row = sqlx::query_as::<_, (u64, u64, u64)>(
        "SELECT bytes_read, lines_scanned, matching_lines 
             FROM job_results 
             WHERE job_id = ?",
        )
        .bind(job_id.0)
        .fetch_optional(pool)
        .await?;

    // let stats = job_row.map(|job| {
    let stats = job_row.map(|(bytes_read, lines_scanned, matching_lines)| Stats {
        bytes_read,
        lines_scanned,
        matching_lines,
    });

    Ok(stats)
}

/// 실행 중 진행량을 저장한다 (6주차 checkpoint). Ok(false)면 그사이 running이 아니게 된 것이다.
// TODO(7주차-0): status IN ('running', 'cancelling')으로. 멈추기 직전까지의 진행량도 남긴다.
// TODO(6주차-0): 구현하세요.
// - UPDATE jobs SET bytes_read = ?, lines_scanned = ?, matching_lines = ?, updated_at = ?
//   WHERE id = ? AND status = 'running' AND version = ?
// - rows_affected() == 0 이면 Ok(false)
// 질문:
// - 이 UPDATE는 version을 올리지 않는다. 올리면 무엇이 깨지나? (finish_succeeded의 WHERE version = ?,
//   run_job이 들고 있는 job.version)  "상태 전이"와 "진행량 기록"은 무엇이 다른가?
// - status = 'running' 조건이 없으면? (Job이 이미 succeeded로 확정된 뒤 늦게 도착한 checkpoint)
// - MySQL은 값이 하나도 바뀌지 않은 행을 rows_affected에 세지 않는다(기본 설정). 여기서는 왜 문제가 안 되나?
//   (updated_at)
pub async fn save_progress(
    pool: &MySqlPool,
    job_id: JobId,
    version: u32,
    stats: Stats,
    now: NaiveDateTime,
) -> Result<bool, sqlx::Error> {
    // todo!("6주차-0: running·version 조건으로 진행 컬럼과 updated_at UPDATE")
    // let update_ret = sqlx::query(
    //     "UPDATE jobs 
    //          SET bytes_read = ?, lines_scanned = ?, matching_lines = ?, updated_at = ?
    //          WHERE id = ? AND status = 'running' AND version = ?"
    //     )
    //     .bind(stats.bytes_read)
    //     .bind(stats.lines_scanned)
    //     .bind(stats.matching_lines)
    //     .bind(now)
    //     .bind(job_id.0)
    //     .bind(version)
    //     .execute(pool)
    //     .await?;
    let update_ret = sqlx::query(
        "UPDATE jobs 
             SET bytes_read = ?, lines_scanned = ?, matching_lines = ?, updated_at = ?
             WHERE id = ? 
                AND status IN ('running', 'cancelling') 
                AND version = ?"
        )
        .bind(stats.bytes_read)
        .bind(stats.lines_scanned)
        .bind(stats.matching_lines)
        .bind(now)
        .bind(job_id.0)
        .bind(version)
        .execute(pool)
        .await?;

    if update_ret.rows_affected() == 0 {
        return Ok(false);
    }
    Ok(true)
}

/// 취소 요청의 결과. api.rs의 cancel_job이 HTTP 응답으로 바꾼다.
#[derive(Debug, PartialEq, Eq)]
pub enum CancelOutcome {
    /// queued였고 지금 cancelled로 확정했다. 이 Job은 시작되지 않는다. → 202
    Cancelled,
    /// 실행 중이라 취소를 요청했다 (7주차: running → cancelling). 실제 중단은 Job task가 확인한 뒤. → 202
    Requested,
    /// 이미 cancelled였다. 다시 요청해도 같은 결과다 (멱등). → 202
    AlreadyCancelled,
    /// 이미 다른 최종 상태(succeeded, failed, timed_out)다. → 409
    AlreadyFinished(JobStatus),
    /// 없는 id → 404
    NotFound,
    /// 1·2단계를 지나쳤는데 비최종 상태이거나, 모르는 status → 500
    Unexpected(String),
}

/// 취소를 요청한다. 대기 중이면 바로 cancelled로 확정하고, 실행 중이면 의도만 기록한다.
// TODO(7주차-0): 2번을 바꾼다. 실행 중이면 status도 cancelling으로 (version은 그대로).
//   UPDATE jobs SET status = 'cancelling', cancel_requested = TRUE, updated_at = ?
//   WHERE id = ? AND status IN ('running', 'cancelling')
//   질문:
//   - 여기서 version을 올리면 실행 중인 Job task의 finish_*와 save_progress는 어떻게 되나?
//     (version은 "이 Job task가 아직 주인인가"를 가리는 표다. 상태 이름이 바뀐다고 주인이 바뀌지는 않는다)
//   - cancelling을 다시 cancelling으로 UPDATE하면? (재취소. CLIENT_FOUND_ROWS, 6주차 남은 질문)
//   - 이 UPDATE만으로 Job이 멈추나? 누가 실제로 멈추게 하나? (Manager의 토큰, 7주차-2)
// TODO(6주차-3): 구현하세요. 조건부 UPDATE를 차례로 시도하고, 둘 다 0행이면 현재 상태를 읽어 이유를 정한다.
// 1. queued → cancelled 확정:
//    UPDATE jobs SET status = 'cancelled', cancel_requested = TRUE, version = version + 1,
//                    finished_at = ?, updated_at = ?
//                WHERE id = ? AND status = 'queued'
//    1행이면 Cancelled
// 2. running(또는 cancelling) → 의도만 기록:
//    UPDATE jobs SET cancel_requested = TRUE, updated_at = ? 
//                WHERE id = ? AND status IN ('running', 'cancelling')
//    1행이면 Requested
// 3. 둘 다 0행: SELECT status → 없으면 NotFound, cancelled면 AlreadyCancelled, 
//    그 밖의 최종 상태면 AlreadyFinished
//    (JobStatus::parse가 None이면? 모르는 status — 무엇을 돌려줄지 정한다)
// 질문:
// - 1번과 Manager의 claim_next_queued가 같은 Job을 동시에 노리면? 둘 다 "status = 'queued'" 조건부 UPDATE다.
//   누가 이기든 결과가 일관된 이유는? 취소가 지면 그 요청은 어디로 가나? (2번)
// - 1번은 version을 올리고 2번은 올리지 않는다. 2번이 version을 올리면 실행 중인 Job의 finish_succeeded는?
// - claim_next_queued의 WHERE에는 version 조건도 있다. 1번에는 없어도 되나?
//   (다른 상태에서 queued로 되돌아오는 경로가 있는가? 있다면 무엇이 달라지나)
// - 2번과 3번 사이에 Job이 끝나면? 3번에서 succeeded를 보고 409. 이 결과는 틀린 것인가?
// - 2번 뒤 실행 중인 Job이 끝까지 돌아 succeeded가 되면 cancel_requested = TRUE인 succeeded가 남는다. 이상한가?
pub async fn request_cancel(
    pool: &MySqlPool,
    job_id: JobId,
    now: NaiveDateTime,
) -> Result<CancelOutcome, sqlx::Error> {
    // todo!("6주차-3: queued면 cancelled, running이면 cancel_requested, 아니면 현재 상태로 판정")
    // [1]. queued → cancelled 확정
    let update_queued = sqlx::query(
        "UPDATE jobs
                SET status = 'cancelled', cancel_requested = TRUE, version = version + 1,
                    finished_at = ?, updated_at = ?
                WHERE id = ? AND status = 'queued'
        ")
        .bind(now)
        .bind(now)
        .bind(job_id.0)
        .execute(pool)
        .await?;

    if update_queued.rows_affected() == 1 {
        return Ok(CancelOutcome::Cancelled);
    }

    // [2]. running(또는 cancelling) → 의도만 기록
    // let update_running = sqlx::query(
    //     "UPDATE jobs
    //             SET cancel_requested = TRUE, updated_at = ?
    //             WHERE id = ? AND status IN ('running', 'cancelling')
    //     ")
    //     .bind(now)
    //     .bind(job_id.0)
    //     .execute(pool)
    //     .await?;
    // (7주차-0) 여기서 status도 cancelling으로 바꾼다. version은 그대로.
    let update_cancelling = sqlx::query(
        "UPDATE jobs
                SET status = 'cancelling', cancel_requested = TRUE, updated_at = ?
                WHERE id = ? AND status IN ('running', 'cancelling')
        ")
        .bind(now)
        .bind(job_id.0)
        .execute(pool)
        .await?;

    if update_cancelling.rows_affected() == 1 {
        return Ok(CancelOutcome::Requested);
    }

    // -- Job이 존재하지 않거나 이미 최종 상태인 경우
    // [3]. 둘 다 0행: SELECT status → 없으면 NotFound, cancelled면 AlreadyCancelled, 
    // 그 밖의 최종 상태면 AlreadyFinished
    let job_status= sqlx::query_scalar::<_, String>(
        "SELECT status FROM jobs WHERE id = ?"
        )
        .bind(job_id.0)
        .fetch_optional(pool)
        .await?;

    let Some(status) = job_status else { 
        return Ok(CancelOutcome::NotFound);
    };
    match JobStatus::parse(&status) {
        Some(JobStatus::Cancelled) => Ok(CancelOutcome::AlreadyCancelled),
        Some(s @ (JobStatus::Succeeded | JobStatus::Failed | JobStatus::TimedOut)) => {
                Ok(CancelOutcome::AlreadyFinished(s))
        },
        Some(_) | None => Ok(CancelOutcome::Unexpected(status)),
    }
}

// ---------------------------------------------------------------------------
// 7주차: 실행 중 취소와 timeout
// ---------------------------------------------------------------------------

/// 멈춘 Job을 확정한다: running/cancelling → cancelled 또는 timed_out. 마지막 진행량도 함께 쓴다.
/// Ok(false)면 다른 경로가 먼저 확정한 것이다.
// TODO(7주차-1): 구현하세요.
// - final_status는 JobStatus::Cancelled 또는 JobStatus::TimedOut만 받는다. 그 밖이면? (호출하는 쪽의 실수 → panic? Err?)
//   bind에는 final_status.as_str()
// - UPDATE jobs SET status = ?, version = version + 1, finished_at = ?, updated_at = ?,
//                   bytes_read = ?, lines_scanned = ?, matching_lines = ?
//   WHERE id = ? AND status IN ('running', 'cancelling') AND version = ?
// - timed_out의 error_code는? (failed와 달리 상태 이름이 이유를 말한다. NULL로 둘지 'job_timeout'을 넣을지 정한다)
// 질문:
// - job_results 행은 쓰지 않는다. 왜? (job_results는 "끝까지 분석한 확정 결과"다)
// - 취소 요청 없이 timeout이 났는데 status가 running이다. 이 UPDATE가 cancelling 조건 없이도 맞나?
// - 반대로, cancelling인데 timeout이 먼저 발동했다. timed_out으로 확정해도 되나, cancelled여야 하나?
pub async fn finish_stopped(
    pool: &MySqlPool,
    job_id: JobId,
    version: u32,
    final_status: JobStatus,
    stats: Stats,
    now: NaiveDateTime,
) -> Result<bool, sqlx::Error> {
    // let _ = (pool, job_id, version, final_status, stats, now);
    // todo!("7주차-1: running/cancelling → cancelled|timed_out (version+1, 진행량 함께)")
    match final_status {
        JobStatus::Cancelled | JobStatus::TimedOut => {},
        other => panic!("finish_stopped: not a stop status: {other:?} (must be Cancelled | TimedOut)"),
    }

    let update_ret = sqlx::query(
        "UPDATE jobs
                SET status = ?, version = version + 1, finished_at = ?, updated_at = ?,
                    bytes_read = ?, lines_scanned = ?, matching_lines = ?
                WHERE id = ?
                    AND status IN ('running', 'cancelling')
                    AND version = ?"
        )
        .bind(final_status.as_str())
        .bind(now)
        .bind(now)
        .bind(stats.bytes_read)
        .bind(stats.lines_scanned)
        .bind(stats.matching_lines)
        .bind(job_id.0)
        .bind(version)
        .execute(pool)
        .await?;

    if update_ret.rows_affected() == 0 {
        return Ok(false);
    }

    Ok(true)
}

/// 10주차: 정상 종료의 유예 시간이 끝나 멈춘 Job → failed + error_code='shutdown', 마지막 진행량 함께 (version+1).
// - finish_stopped(cancelled|timed_out)와 같은 모양이고 status·error_code만 다르다.
// - 9주차 process_interrupted(다음 프로세스가 짐작으로 기록)와 달리, 그 Job을 실행하던 task가 직접 기록한다.
//   그래서 DB만 보고도 "정상 종료로 멈춤(shutdown)"과 "강제 종료·결과 모름(process_interrupted)"이 구분된다.
pub async fn finish_shutdown(
    pool: &MySqlPool,
    job_id: JobId,
    version: u32,
    stats: Stats,
    now: NaiveDateTime,
) -> Result<bool, sqlx::Error> {
    let update_ret = sqlx::query(
        "UPDATE jobs
            SET status = 'failed', error_code = 'shutdown', version = version + 1,
                finished_at = ?, updated_at = ?,
                bytes_read = ?, lines_scanned = ?, matching_lines = ?
          WHERE id = ?
            AND status IN ('running', 'cancelling')
            AND version = ?",
    )
    .bind(now)
    .bind(now)
    .bind(stats.bytes_read)
    .bind(stats.lines_scanned)
    .bind(stats.matching_lines)
    .bind(job_id.0)
    .bind(version)
    .execute(pool)
    .await?;

    Ok(update_ret.rows_affected() > 0)
}

/// 이 인스턴스가 실행 중인 Job 가운데 취소가 요청된(cancelling) Job의 id.
/// Manager가 tick마다 읽어, 메모리 통지(ManagerCommand::Cancel)가 누락돼도 토큰을 취소하게 한다.
// TODO(7주차-1): 구현하세요.
// - SELECT id FROM jobs WHERE status = 'cancelling' AND owner_id = ?
//   query_scalar::<_, u64>(…).fetch_all(pool) → Vec<JobId>
// 질문:
// - owner_id 조건이 없으면? (다른 인스턴스의 Job. 첫 완성본은 단일 인스턴스지만 9주차 복구에서 의미가 생긴다)
// - 이 SELECT는 어떤 인덱스를 타나? (idx_jobs_status_created: status 등호. EXPLAIN으로 확인)
// - 이미 토큰을 취소한 Job도 tick마다 다시 나온다. 문제가 되나? (cancel()은 여러 번 불러도 같다 — 멱등)
pub async fn list_cancelling(pool: &MySqlPool, owner_id: &str) -> Result<Vec<JobId>, sqlx::Error> {
    // let _ = (pool, owner_id);
    // todo!("7주차-1: SELECT id … WHERE status = 'cancelling' AND owner_id = ?")
    let job_ids = sqlx::query_scalar::<_, u64>(
        "SELECT id FROM jobs 
            WHERE status = 'cancelling' AND owner_id = ?"
        )
        .bind(owner_id)
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(JobId) //== map(|id| JobId(id)); tuple struct 이름은 그 자체가 함수이다.
        .collect();

    Ok(job_ids)
}

/// 9주차: 시작할 때 정리한 결과. Manager가 로그로 남긴다.
#[derive(Debug, Default)]
pub struct RecoveryReport {
    /// 이전 프로세스의 running·cancelling → failed(process_interrupted)
    pub interrupted: Vec<JobId>,
    /// 취소 의도가 저장된 queued → cancelled
    pub cancelled: Vec<JobId>,
    /// 정리 뒤 남은 queued 수 (Manager가 평소처럼 claim해 다시 실행한다)
    pub queued: u64,
}

/// 9주차: 시작할 때 한 번, 이전 프로세스가 남긴 "끝나지 않은" Job을 정리한다 (계획서 §4 복구 정책).
// 전제: 단일 인스턴스. 이 함수가 도는 시점에는 이 프로세스가 아직 아무것도 claim하지 않았다
//   → 지금 DB에 있는 running·cancelling은 모두 주인(Job task)이 없다.
//   owner_id로 거르지 않는 이유: HOSTNAME은 컨테이너를 다시 만들 때마다 바뀌고(지금까지 17개),
//   cargo watch 재시작은 같은 HOSTNAME으로 새 프로세스를 띄운다. owner_id는 "누가 실행했나"의 기록일 뿐
//   "그 실행이 아직 살아 있나"를 알려 주지 않는다.
// TODO(9주차-1): 구현하세요. 지금은 아무것도 하지 않는다 (8주차와 같음).
// 하나의 transaction 안에서 (pool.begin() → … → tx.commit()):
// 1. SELECT id FROM jobs WHERE status IN ('running', 'cancelling') FOR UPDATE   → interrupted
//    UPDATE jobs SET status = 'failed', error_code = 'process_interrupted',
//                    finished_at = ?, updated_at = ?, version = version + 1
//      WHERE status IN ('running', 'cancelling')
// 2. SELECT id FROM jobs WHERE status = 'queued' AND cancel_requested = TRUE FOR UPDATE   → cancelled
//    UPDATE jobs SET status = 'cancelled', finished_at = ?, updated_at = ?, version = version + 1
//      WHERE status = 'queued' AND cancel_requested = TRUE
// 3. SELECT COUNT(*) FROM jobs WHERE status = 'queued'   → queued
// (진행 컬럼 bytes_read 등은 건드리지 않는다: "어디까지 했나"의 마지막 기록으로 남긴다)
// 질문:
// - 왜 transaction과 FOR UPDATE인가? SELECT로 얻은 id 목록과 UPDATE가 바꾼 행이 같다고 어떻게 보장하나?
//   (이 사이에 POST /jobs/{id}/cancel이 running → cancelling으로 바꿀 수 있다. handler는 Manager와 따로 돈다)
// - version을 왜 올리나? 전제(이전 프로세스는 죽었다)가 틀려서 옛 Job task가 아직 살아 있다면,
//   그 task의 finish_*는 어떻게 되나? (8주차 fencing)
// - 이 함수가 COMMIT 결과를 모른 채 실패하면(8주차) 다시 불러도 안전한가? 두 번째 실행은 무엇을 찾나?
// - cancelling이었던 Job은 사용자가 취소를 원했다. 그래도 cancelled가 아니라 failed(process_interrupted)인 이유는?
//   (계획서 §4. "멈췄다"를 확인한 것은 Job task뿐인데, 그 task가 없다)
// - 2번 상태(queued + cancel_requested)는 지금 코드에서 생기나? (6주차 request_cancel: queued는 바로 cancelled)
//   그런데도 규칙을 두는 이유는?
// - 입력 파일이 사라진 queued는? 여기서 확인해야 하나? (claim 뒤 resolve_input_path → failed(input_missing), 4주차 실험 C)
pub async fn recover_on_startup(
    pool: &MySqlPool,
    now: NaiveDateTime,
) -> Result<RecoveryReport, sqlx::Error> {
    let mut tx = pool.begin().await?;
    
    // 1]. SELECT id FROM jobs WHERE status IN ('running', 'cancelling') FOR UPDATE -> interrupted
    let select_ret = sqlx::query_scalar::<_, u64>(
        "SELECT id 
             FROM jobs 
             WHERE status IN ('running', 'cancelling') FOR UPDATE"
        )
        .fetch_all(&mut *tx)
        .await?;

    let interrupted: Vec<JobId> = select_ret.into_iter()
        .map(|job_id| JobId(job_id))
        .collect();
    
    let _update_ret = sqlx::query(
        "UPDATE jobs 
             SET status = 'failed', error_code = 'process_interrupted', finished_at = ?, 
                updated_at = ?, version = version + 1
             WHERE status IN ('running', 'cancelling')"
        )
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
     
     // 2]. SELECT id FROM jobs WHERE status = 'queued' AND cancel_requested = TRUE FOR UPDATE -> cancelled
     let select_ret = sqlx::query_scalar::<_, u64>(
        "SELECT id 
             FROM jobs 
             WHERE status = 'queued' AND cancel_requested = TRUE FOR UPDATE"
        )
        .fetch_all(&mut *tx)
        .await?; 

    let cancelled: Vec<JobId> = select_ret.into_iter()
        .map(JobId)  // === .map(|job_id| JobId(job_id))
        .collect();

    let _update_ret = sqlx::query(
        "UPDATE jobs 
             SET status = 'cancelled', finished_at = ?, updated_at = ?, version = version + 1
             WHERE status = 'queued' AND cancel_requested = TRUE"
        )
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;

    // 3]. SELECT COUNT(*) FROM jobs WHERE status = 'queued' -> queued
    let select_ret = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) 
             FROM jobs 
             WHERE status = 'queued'"
        )
        .fetch_one(&mut *tx)
        .await?;
    let queued = select_ret as u64;

    tx.commit().await?;

    Ok(RecoveryReport {
        interrupted,
        cancelled,
        queued,
    })
}
