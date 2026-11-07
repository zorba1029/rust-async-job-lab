// 요청, 응답, Job 상태 타입 (계획서 §14 model.rs).

use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use std::path::Path;

use crate::analyzer::{Stats, resolve_input_path};
use crate::error::ApiError;

/// 접수 시점에 jobs.timeout_ms에 저장하는 실행 예산. 서버 설정이 바뀌어도 이미 접수된 Job의 의미는 그대로다.
pub const DEFAULT_JOB_TIMEOUT_MS: u32 = 60_000;

// ---------------------------------------------------------------------------
// Job 상태
// ---------------------------------------------------------------------------

/// JSON에서는 snake_case 문자열로 나간다 ("queued", "timed_out" ...).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}

impl JobStatus {
    /// 모든 상태. 지금은 테스트에서 as_str/parse가 서로 맞는지 확인하는 데만 쓴다.
    #[allow(dead_code)]
    pub const ALL: [JobStatus; 7] = [
        JobStatus::Queued,
        JobStatus::Running,
        JobStatus::Cancelling,
        JobStatus::Succeeded,
        JobStatus::Failed,
        JobStatus::Cancelled,
        JobStatus::TimedOut,
    ];

    /// DB의 jobs.status 값. 0001 migration의 chk_jobs_status와 같은 문자열이어야 한다.
    pub fn as_str(self) -> &'static str {
        match self {
            JobStatus::Queued => "queued",
            JobStatus::Running => "running",
            JobStatus::Cancelling => "cancelling",
            JobStatus::Succeeded => "succeeded",
            JobStatus::Failed => "failed",
            JobStatus::Cancelled => "cancelled",
            JobStatus::TimedOut => "timed_out",
        }
    }

    /// DB에서 읽은 문자열 → JobStatus. 모르는 값이면 None.
    pub fn parse(s: &str) -> Option<JobStatus> {
        // as_str과 표가 두 벌이다. 한쪽만 고치면 status_round_trips_and_rejects_unknown 테스트가 잡는다.
        // (표를 하나로 두려면: JobStatus::ALL.into_iter().find(|st| st.as_str() == s))
        match s {
            "queued" => Some(JobStatus::Queued),
            "running" => Some(JobStatus::Running),
            "cancelling" => Some(JobStatus::Cancelling),
            "succeeded" => Some(JobStatus::Succeeded),
            "failed" => Some(JobStatus::Failed),
            "cancelled" => Some(JobStatus::Cancelled),
            "timed_out" => Some(JobStatus::TimedOut),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// 외부 Job ID
// ---------------------------------------------------------------------------

/// API에 보이는 ID는 "job-42", DB 키는 BIGINT UNSIGNED 42. 내부 키 타입을 API 계약과 분리한다.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct JobId(pub u64);

impl JobId {
    pub fn to_external(self) -> String {
        format!("job-{}", self.0)
    }

    /// "job-42" → Some(JobId(42)). 형식이 다르면 None.
    // "042"와 "+42"도 u64::from_str은 42로 읽는다. 그대로 허용하면 같은 Job이 여러 표기로 흩어진다
    // (로그 검색, 캐시 키). 다시 to_external로 바꿔 입력과 같을 때만 받아 표기를 하나로 고정한다.
    pub fn parse_external(s: &str) -> Option<JobId> {
        // --let rest_part = s.strip_prefix("job-")?;
        // --let id = rest_part.parse::<u64>().ok()?;
        // let id = s.strip_prefix("job-")?.parse::<u64>().ok()?;
        // let job_id = JobId(id);
        // (job_id.to_external() == s).then_some(job_id)
        let digits = s.strip_prefix("job-")?;
        if digits != "0" && digits.starts_with(['0', '+']) {
            return None; // "042", "+42", "+0", "00" 거절
        }
        digits.parse().ok().map(JobId)
    }
}

// ---------------------------------------------------------------------------
// 요청·응답 본문
// ---------------------------------------------------------------------------

/// POST /jobs 본문: {"file": "sample.log", "contains": "ERROR"}
#[derive(Debug, Deserialize)]
pub struct CreateJobRequest {
    pub file: String,
    pub contains: String,
}

impl CreateJobRequest {
    /// DB에 넣기 전에 요청을 검사한다. 파일이 실제로 있는지는 보지 않는다 (실행할 때 input_missing).
    pub fn validate(&self) -> Result<(), ApiError> {
        // - file: 형식만 검사한다. 검사 대상은 resolve_input_path의 두 번째 인자(input_key)이고,
        //   첫 번째 인자(기준 디렉터리)는 결과 경로에만 쓰이므로 아무 경로나 넘긴다.
        // - contains: 비었거나 '\n'이 있으면 거절 ('\n'으로 자른 행에는 '\n'이 없어 절대 매칭되지 않는다).
        // - 길이: VARCHAR(255)는 "문자" 수다. len()은 바이트라 한글 255자(765바이트)를 잘못 거절한다.
        //   이 검사가 없으면 MySQL이 INSERT를 거절해 400이 아니라 503이 된다.
        resolve_input_path(Path::new("/"), &self.file).map_err(|_| ApiError::InvalidPath)?;

        if self.contains.is_empty() {
            return Err(ApiError::EmptyPattern);
        }
        // --self.contains.is_empty().then_some(ApiError::EmptyPattern).map_or(Ok(()), Err)?;
        // --CreateJobRequest::ensure(!self.contains.is_empty(), ApiError::EmptyPattern)?;

        if self.contains.contains('\n') {
            return Err(ApiError::PatternHasNewline);
        }
        // --self.contains.contains('\n').then_some(ApiError::PatternHasNewline).map_or(Ok(()), Err)?;
        // --CreateJobRequest::ensure(!self.contains.contains('\n'), ApiError::PatternHasNewline)?;

        if self.file.chars().count() > 255 || self.contains.chars().count() > 255 {
            return Err(ApiError::FieldTooLong);
        }
        // --CreateJobRequest::ensure(
        //     self.file.chars().count() <= 255 && self.contains.chars().count() <= 255,
        //     ApiError::FieldTooLong
        // )?;

        Ok(())
    }

    /// --- use .then_some()
    pub fn validate_v1(&self) -> Result<(), ApiError> {
        // - file: 형식만 검사한다. 검사 대상은 resolve_input_path의 두 번째 인자(input_key)이고,
        //   첫 번째 인자(기준 디렉터리)는 결과 경로에만 쓰이므로 아무 경로나 넘긴다.
        // - contains: 비었거나 '\n'이 있으면 거절 ('\n'으로 자른 행에는 '\n'이 없어 절대 매칭되지 않는다).
        // - 길이: VARCHAR(255)는 "문자" 수다. len()은 바이트라 한글 255자(765바이트)를 잘못 거절한다.
        //   이 검사가 없으면 MySQL이 INSERT를 거절해 400이 아니라 503이 된다.
        resolve_input_path(Path::new("/"), &self.file).map_err(|_| ApiError::InvalidPath)?;

        self.contains
            .is_empty()
            .then_some(ApiError::EmptyPattern)
            .map_or(Ok(()), Err)?;

        self.contains
            .contains('\n')
            .then_some(ApiError::PatternHasNewline)
            .map_or(Ok(()), Err)?;

        if self.file.chars().count() > 255 || self.contains.chars().count() > 255 {
            return Err(ApiError::FieldTooLong);
        }

        Ok(())
    }

    // -- validate_v2 helper
    fn ensure(condition: bool, err: ApiError) -> Result<(), ApiError> {
        if condition { Ok(()) } else { Err(err) }
    }

    /// --- use ensure()
    pub fn validate_v2(&self) -> Result<(), ApiError> {
        // - file: 형식만 검사한다. 검사 대상은 resolve_input_path의 두 번째 인자(input_key)이고,
        //   첫 번째 인자(기준 디렉터리)는 결과 경로에만 쓰이므로 아무 경로나 넘긴다.
        // - contains: 비었거나 '\n'이 있으면 거절 ('\n'으로 자른 행에는 '\n'이 없어 절대 매칭되지 않는다).
        // - 길이: VARCHAR(255)는 "문자" 수다. len()은 바이트라 한글 255자(765바이트)를 잘못 거절한다.
        //   이 검사가 없으면 MySQL이 INSERT를 거절해 400이 아니라 503이 된다.
        resolve_input_path(Path::new("/"), &self.file).map_err(|_| ApiError::InvalidPath)?;

        CreateJobRequest::ensure(!self.contains.is_empty(), ApiError::EmptyPattern)?;

        CreateJobRequest::ensure(!self.contains.contains('\n'), ApiError::PatternHasNewline)?;

        CreateJobRequest::ensure(
            self.file.chars().count() <= 255 && self.contains.chars().count() <= 255,
            ApiError::FieldTooLong,
        )?;

        Ok(())
    }

    // -- rule list
    pub fn validate_v3(&self) -> Result<(), ApiError> {
        let rules = [
            (self.contains.is_empty(), ApiError::EmptyPattern),
            (self.contains.contains('\n'), ApiError::PatternHasNewline),
            (
                self.file.chars().count() > 255 || self.contains.chars().count() > 255,
                ApiError::FieldTooLong,
            ),
        ];

        resolve_input_path(Path::new("/"), &self.file).map_err(|_| ApiError::InvalidJobId)?;

        if let Some((_, err)) = rules.into_iter().find(|(failed, _)| *failed) {
            return Err(err);
        }

        Ok(())
    }
}

/// POST /jobs 202 본문
#[derive(Debug, Serialize)]
pub struct JobAccepted {
    pub job_id: String,
    pub status: JobStatus,
}

/// POST /jobs/{id}/cancel 202 본문 (6주차).
/// status는 취소 처리 직후의 상태다: queued였으면 cancelled, 실행 중이면 그대로 running(의도만 기록).
#[derive(Debug, Serialize)]
pub struct CancelAccepted {
    pub job_id: String,
    pub status: JobStatus,
    pub cancel_requested: bool,
}

/// GET /jobs/{id} 200 본문. 시각은 KST에 +09:00을 붙여 내보낸다 (예: 2026-10-17T11:00:00.123+09:00).
#[derive(Debug, Serialize)]
pub struct JobView {
    pub job_id: String,
    pub status: JobStatus,
    pub file: String,
    pub contains: String,
    /// 마지막으로 저장된 진행량 (확정 결과가 아니다)
    pub progress: Stats,
    pub created_at: DateTime<FixedOffset>,
    pub started_at: Option<DateTime<FixedOffset>>,
    pub finished_at: Option<DateTime<FixedOffset>>,
    /// progress를 저장한 시각
    pub updated_at: DateTime<FixedOffset>,
    pub cancel_requested: bool,
    pub error_code: Option<String>,
    /// 확정 결과 (job_results). succeeded일 때만 있다. progress와 달리 commit된 최종값이다.
    pub result: Option<Stats>,
}

#[cfg(test)]
mod tests {
    use super::*;

    // 상태 문자열

    #[test]
    fn status_strings_match_db_check_constraint() {
        let strings: Vec<&str> = JobStatus::ALL.iter().map(|s| s.as_str()).collect();
        assert_eq!(
            strings,
            [
                "queued",
                "running",
                "cancelling",
                "succeeded",
                "failed",
                "cancelled",
                "timed_out"
            ]
        );
    }

    #[test]
    fn status_round_trips_and_rejects_unknown() {
        for status in JobStatus::ALL {
            assert_eq!(JobStatus::parse(status.as_str()), Some(status));
        }
        for unknown in ["", "QUEUED", "Queued", "done", "queued "] {
            assert_eq!(JobStatus::parse(unknown), None, "{unknown:?}");
        }
    }

    // 외부 Job ID

    #[test]
    fn job_id_round_trips() {
        assert_eq!(JobId(42).to_external(), "job-42");
        assert_eq!(JobId::parse_external("job-42"), Some(JobId(42)));
        assert_eq!(
            JobId::parse_external("job-18446744073709551615"),
            Some(JobId(u64::MAX))
        );
    }

    #[test]
    fn job_id_rejects_other_spellings() {
        for s in [
            "",
            "42",
            "job-",
            "job",
            "job-abc",
            "job--1",
            "job-+42",
            "job-042",
            "job-4 2",
            "JOB-42",
            "job-18446744073709551616",
        ] {
            assert_eq!(JobId::parse_external(s), None, "{s:?} should be rejected");
        }
    }

    // 요청 검증

    fn request(file: &str, contains: &str) -> CreateJobRequest {
        CreateJobRequest {
            file: file.to_owned(),
            contains: contains.to_owned(),
        }
    }

    #[test]
    fn valid_request_passes() {
        assert!(request("sample.log", "ERROR").validate().is_ok());
        assert!(request("sample.log", "분석").validate().is_ok());
    }

    #[test]
    fn invalid_requests_are_rejected_with_codes() {
        let cases = [
            (request("../etc/passwd", "ERROR"), "invalid_path"),
            (request("", "ERROR"), "invalid_path"),
            (request("sample.log", ""), "empty_pattern"),
            (request("sample.log", "ERROR\nat"), "pattern_has_newline"),
            (request(&"a".repeat(256), "ERROR"), "field_too_long"),
            (request("sample.log", &"E".repeat(256)), "field_too_long"),
        ];
        for (req, code) in cases {
            let err = req.validate().expect_err(code);
            assert_eq!(
                err.code(),
                code,
                "file={:?} contains={:?}",
                req.file,
                req.contains
            );
        }
    }

    #[test]
    fn length_limit_counts_characters_not_bytes() {
        // "가"는 UTF-8로 3바이트. 255자 = 765바이트지만 VARCHAR(255) utf8mb4에 들어간다.
        assert!(request("sample.log", &"가".repeat(255)).validate().is_ok());
        assert_eq!(
            request("sample.log", &"가".repeat(256))
                .validate()
                .unwrap_err()
                .code(),
            "field_too_long"
        );
    }
}
