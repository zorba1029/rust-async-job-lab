-- 0001: jobs 테이블 (계획서 §4 MySQL 데이터 모델)
--
-- 규칙
-- - 한 번 적용된 파일은 수정하지 않는다. sqlx가 checksum을 기록하므로 내용을 바꾸면
--   다음 실행이 실패한다. 변경은 0002_... 처럼 새 파일로 추가한다.
--   (개발 초기에 스키마를 다시 짜려면 `docker compose down -v`로 DB를 초기화한다)
-- - MySQL DDL은 암묵적 commit을 일으켜 transaction으로 되돌릴 수 없다.
--
-- 설계
-- - status = 'queued'인 행들이 영속 대기열이다. 메모리 채널은 통지용 캐시일 뿐이다.
-- - 시간은 DATETIME(3), UTC. 값은 애플리케이션이 명시한다
--   (sqlx는 세션 time_zone을 '+00:00'으로 두지만, mysql CLI 세션은 서버 설정을 따른다).
-- - 로그 원문은 넣지 않고 input_key(입력 디렉터리 기준 상대 경로)로 참조한다.
-- - 확정 결과(job_results)는 0002에서 추가한다.

CREATE TABLE jobs (
    -- 작업 입력과 현재 상태
    id               BIGINT UNSIGNED  NOT NULL AUTO_INCREMENT,  -- API에는 "job-{id}"로 노출
    input_key        VARCHAR(255)     NOT NULL,
    contains         VARCHAR(255)     NOT NULL,                 -- 대소문자 구분 비교는 Rust 쪽에서 한다
    status           VARCHAR(16)      NOT NULL,
    version          INT UNSIGNED     NOT NULL DEFAULT 0,       -- 조건부 UPDATE로 경합을 판정

    -- 실행 메타데이터
    created_at       DATETIME(3)      NOT NULL,
    started_at       DATETIME(3)      NULL,                     -- Running 전이 시
    finished_at      DATETIME(3)      NULL,                     -- 최종 상태 확정 시
    owner_id         VARCHAR(64)      NULL,                     -- 실행 중인 backend 인스턴스

    -- 제어와 오류
    cancel_requested BOOLEAN          NOT NULL DEFAULT FALSE,   -- 취소 의도 (실제 종료와 별개)
    timeout_ms       INT UNSIGNED     NOT NULL,                 -- 접수 시점의 실제 적용값
    error_code       VARCHAR(32)      NULL,                     -- 기계용 코드만 (메시지·경로 금지)

    -- 진행 checkpoint (마지막 저장값이며 확정 결과가 아니다)
    bytes_read       BIGINT UNSIGNED  NOT NULL DEFAULT 0,
    lines_scanned    BIGINT UNSIGNED  NOT NULL DEFAULT 0,
    matching_lines   BIGINT UNSIGNED  NOT NULL DEFAULT 0,
    updated_at       DATETIME(3)      NOT NULL,                 -- 진행량 저장 시 명시적으로 갱신

    PRIMARY KEY (id),

    CONSTRAINT chk_jobs_status CHECK (status IN (
        'queued', 'running', 'cancelling',
        'succeeded', 'failed', 'cancelled', 'timed_out'
    )),
    CONSTRAINT chk_jobs_contains_not_empty CHECK (contains <> ''),

    -- 대기 Job을 오래된 순으로 찾기, 대기 수 집계, 복구 시 Running 정리.
    -- InnoDB 보조 인덱스는 PK를 포함하므로 실제로는 (status, created_at, id) 순서다.
    INDEX idx_jobs_status_created (status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
