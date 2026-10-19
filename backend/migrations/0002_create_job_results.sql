-- 0002: job_results 테이블 (계획서 §4, 4주차)
--
-- jobs의 진행 컬럼(bytes_read 등)은 "마지막으로 저장한 checkpoint"이고, 실패한 Job에도 값이 남는다.
-- job_results의 행은 status='succeeded'와 같은 transaction으로 commit된 확정 결과다.
-- 즉 이 테이블에 행이 있다는 것 자체가 "결과가 확정됐다"는 뜻이다.
--
-- - job_id는 PK이자 FK. jobs.id와 타입이 정확히 같아야 한다 (BIGINT UNSIGNED).
-- - ON DELETE CASCADE: 보관 한도에 따라 jobs 행을 지우면 결과도 함께 지운다 (계획서 §9).
-- - created_at은 결과를 확정한 시각이며 KST다 (backend/src/clock.rs).

CREATE TABLE job_results (
    job_id          BIGINT UNSIGNED  NOT NULL,
    bytes_read      BIGINT UNSIGNED  NOT NULL,
    lines_scanned   BIGINT UNSIGNED  NOT NULL,
    matching_lines  BIGINT UNSIGNED  NOT NULL,
    created_at      DATETIME(3)      NOT NULL,

    PRIMARY KEY (job_id),
    CONSTRAINT fk_job_results_job
        FOREIGN KEY (job_id) REFERENCES jobs (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
