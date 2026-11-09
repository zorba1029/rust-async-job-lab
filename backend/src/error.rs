// 서비스 오류와 HTTP 응답 변환 (계획서 §14 error.rs).
//
// 모든 Job API 오류는 같은 모양으로 나간다: 상태 코드 + {"error": "<code>"}
// code는 기계용이며 jobs.error_code와 같은 어휘를 쓴다. 메시지에 경로, 로그 내용, SQL을 넣지 않는다.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;

use crate::model::JobId;

#[derive(Debug)]
pub enum ApiError {
    /// 본문이 JSON이 아니거나 필드가 빠짐/타입이 틀림 (axum JsonRejection)
    InvalidJson,
    InvalidPath,
    EmptyPattern,
    PatternHasNewline,
    FieldTooLong,
    /// "job-42" 형식이 아님
    InvalidJobId,
    JobNotFound,
    /// DB에 닿지 못했거나(연결, pool 대기 timeout) 쿼리·commit이 실패함.
    /// 이 경우 202를 주지 않는다. 접수됐는지 확실하지 않을 수 있다(commit 응답 유실 — 8주차).
    Database(sqlx::Error),
    /// DB에 저장된 값이 예상과 다름 (예: 모르는 status). 우리 코드나 데이터의 버그.
    CorruptRow,
    /// 5주차: 대기(queued) Job이 이미 Q개다. 저장하지 않았다.
    QueueFull,
    /// 5주차: Manager에게 접수를 맡기려는 요청이 이미 C개 줄 서 있다 (명령 채널이 가득 참). 저장하지 않았다.
    AdmissionBusy,
    /// 5주차: Manager가 없다 (명령 채널이 닫혔거나 응답 없이 사라짐). 저장 여부를 알 수 없을 수 있다.
    ManagerUnavailable,
    /// 6주차: 이미 최종 상태(succeeded, failed, timed_out)인 Job을 취소하려 함. cancelled는 멱등이라 여기 오지 않는다.
    JobAlreadyFinished,
    /// 8주차: COMMIT을 보냈지만 결과를 모른다. 저장됐을 수도 있다.
    /// 503(Database)은 "확실히 저장 안 됨, 다시 보내도 됨"으로 남겨 두고, 이것은 500 + job_id로 구분한다.
    /// 클라이언트는 다시 보내기 전에 GET /jobs/{job_id}: 200이면 접수됨(다시 보내면 중복), 404면 안 됨.
    CommitUnknown(JobId),
    /// 10주차: 종료 중이다 (SIGTERM을 받음). 저장하지 않았다. 다른 인스턴스나 재시작 뒤에 다시 보내면 된다.
    ShuttingDown,
}

impl ApiError {
    pub fn code(&self) -> &'static str {
        match self {
            ApiError::InvalidJson => "invalid_json",
            ApiError::InvalidPath => "invalid_path",
            ApiError::EmptyPattern => "empty_pattern",
            ApiError::PatternHasNewline => "pattern_has_newline",
            ApiError::FieldTooLong => "field_too_long",
            ApiError::InvalidJobId => "invalid_job_id",
            ApiError::JobNotFound => "job_not_found",
            ApiError::Database(_) => "database_unavailable",
            ApiError::CorruptRow => "internal_error",
            ApiError::QueueFull => "queue_full",
            ApiError::AdmissionBusy => "admission_busy",
            ApiError::ManagerUnavailable => "manager_unavailable",
            ApiError::JobAlreadyFinished => "job_already_finished",
            ApiError::CommitUnknown(_) => "commit_unknown",
            ApiError::ShuttingDown => "shutting_down",
        }
    }

    pub fn status(&self) -> StatusCode {
        match self {
            ApiError::InvalidJson
            | ApiError::InvalidPath
            | ApiError::EmptyPattern
            | ApiError::PatternHasNewline
            | ApiError::FieldTooLong
            | ApiError::InvalidJobId => StatusCode::BAD_REQUEST,
            ApiError::JobNotFound => StatusCode::NOT_FOUND,
            // 요청은 올바르지만 Job의 현재 상태와 맞지 않는다
            ApiError::JobAlreadyFinished => StatusCode::CONFLICT,
            // 계획서 §6: DB 준비 실패나 포화는 503
            ApiError::Database(_) => StatusCode::SERVICE_UNAVAILABLE,
            ApiError::CorruptRow | ApiError::CommitUnknown(_) => StatusCode::INTERNAL_SERVER_ERROR,
            // 계획서 §6: 대기열이 가득 찼으면 유효한 요청이라도 503으로 거절한다
            ApiError::QueueFull
            | ApiError::AdmissionBusy
            | ApiError::ManagerUnavailable
            | ApiError::ShuttingDown => {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
    }
}

// `?`로 sqlx 오류를 바로 ApiError로 바꿀 수 있게 한다.
impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        ApiError::Database(e)
    }
}

/// create_job에서 manager.admit(...).await?로 쓰기 위한 변환.
impl From<crate::manager::AdmitError> for ApiError {
    fn from(e: crate::manager::AdmitError) -> Self {
        use crate::manager::AdmitError;
        match e {
            AdmitError::Busy => ApiError::AdmissionBusy,
            AdmitError::QueueFull => ApiError::QueueFull,
            AdmitError::ManagerGone => ApiError::ManagerUnavailable,
            AdmitError::Database(e) => ApiError::Database(e),
            AdmitError::CommitUnknown(job_id) => ApiError::CommitUnknown(job_id),
        }
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: &'static str,
    /// 8주차: commit_unknown일 때만. 클라이언트가 GET으로 확인할 id
    #[serde(skip_serializing_if = "Option::is_none")]
    job_id: Option<String>,
}

// handler가 Result<_, ApiError>를 반환하면 axum이 Err 쪽을 이 구현으로 응답으로 바꾼다.
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        // 원인은 서버 로그에만 남긴다. 응답에는 code만 나간다.
        if let ApiError::Database(e) = &self {
            tracing::warn!(error = %e, "api: database error");
        }
        let job_id = match &self {
            ApiError::CommitUnknown(id) => Some(id.to_external()),
            _ => None,
        };
        (self.status(), Json(ErrorBody { error: self.code(), job_id })).into_response()
    }
}
