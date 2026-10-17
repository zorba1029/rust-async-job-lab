// 요청, 응답, Job 상태 타입 (계획서 §14 model.rs).

use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};

use crate::analyzer::Stats;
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
        // TODO: variant마다 문자열을 돌려준다.
        //   'queued', 'running', 'cancelling', 'succeeded', 'failed', 'cancelled', 'timed_out'
        todo!("JobStatus::as_str")
    }

    /// DB에서 읽은 문자열 → JobStatus. 모르는 값이면 None.
    pub fn parse(s: &str) -> Option<JobStatus> {
        // TODO: as_str의 반대. 두 함수가 같은 표를 쓰도록 ALL과 as_str을 이용하면 한쪽만 고치는 실수를 막을 수 있다.
        let _ = s;
        todo!("JobStatus::parse")
    }
}

// ---------------------------------------------------------------------------
// 외부 Job ID
// ---------------------------------------------------------------------------

/// API에 보이는 ID는 "job-42", DB 키는 BIGINT UNSIGNED 42. 내부 키 타입을 API 계약과 분리한다.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobId(pub u64);

impl JobId {
    pub fn to_external(self) -> String {
        // TODO: "job-{id}"
        todo!("JobId::to_external")
    }

    /// "job-42" → Some(JobId(42)). 형식이 다르면 None.
    pub fn parse_external(s: &str) -> Option<JobId> {
        // TODO:
        // 1. "job-" 접두사를 떼어 낸다. (str::strip_prefix)
        // 2. 나머지를 u64로 파싱한다.
        // 3. 같은 Job을 가리키는 표기는 하나만 허용한다. 아래 테스트를 보자.
        //
        // 생각해 볼 것:
        // - "042".parse::<u64>()와 "+42".parse::<u64>()는 무엇을 반환할까?
        //   그대로 허용하면 "job-42", "job-042", "job-+42"가 모두 같은 Job이 된다. 왜 문제가 될 수 있나?
        // - 파싱한 값을 다시 to_external로 바꿨을 때 입력과 같은지 비교하면 무엇이 해결되나?
        let _ = s;
        todo!("JobId::parse_external")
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
        // TODO:
        // 1. file: crate::analyzer::resolve_input_path로 형식만 검사한다. 실패하면 ApiError::InvalidPath
        //    (input_dir은 형식 검사에 영향이 없으므로 아무 경로나 넘겨도 된다. 예: Path::new("/"))
        // 2. contains가 비어 있으면 ApiError::EmptyPattern
        // 3. contains에 '\n'이 있으면 ApiError::PatternHasNewline
        //    (행은 '\n'으로 잘리므로 이런 검색어는 어떤 행에도 매칭되지 않는다 — 2주차 남은 질문)
        // 4. 길이가 jobs 컬럼(VARCHAR(255))을 넘으면 ApiError::FieldTooLong
        //    VARCHAR(255)의 255는 바이트가 아니라 "문자" 수다. String::len()과 chars().count() 중 무엇을 써야 할까?
        todo!("CreateJobRequest::validate")
    }
}

/// POST /jobs 202 본문
#[derive(Debug, Serialize)]
pub struct JobAccepted {
    pub job_id: String,
    pub status: JobStatus,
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
            ["queued", "running", "cancelling", "succeeded", "failed", "cancelled", "timed_out"]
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
        assert_eq!(JobId::parse_external("job-18446744073709551615"), Some(JobId(u64::MAX)));
    }

    #[test]
    fn job_id_rejects_other_spellings() {
        for s in ["", "42", "job-", "job", "job-abc", "job--1", "job-+42", "job-042", "job-4 2", "JOB-42", "job-18446744073709551616"] {
            assert_eq!(JobId::parse_external(s), None, "{s:?} should be rejected");
        }
    }

    // 요청 검증

    fn request(file: &str, contains: &str) -> CreateJobRequest {
        CreateJobRequest { file: file.to_owned(), contains: contains.to_owned() }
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
            assert_eq!(err.code(), code, "file={:?} contains={:?}", req.file, req.contains);
        }
    }

    #[test]
    fn length_limit_counts_characters_not_bytes() {
        // "가"는 UTF-8로 3바이트. 255자 = 765바이트지만 VARCHAR(255) utf8mb4에 들어간다.
        assert!(request("sample.log", &"가".repeat(255)).validate().is_ok());
        assert_eq!(
            request("sample.log", &"가".repeat(256)).validate().unwrap_err().code(),
            "field_too_long"
        );
    }
}
