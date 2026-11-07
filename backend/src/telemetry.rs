// 8주차: 로그 출력 설정 (tracing).
//
// - 코드에서는 info!/warn!/error!/debug!로 "사건"을 남긴다. 어디에 어떤 형식으로 쓸지는 여기서 한 번 정한다.
// - 메시지 문자열보다 필드(key=value)를 쓴다: job_id=job-12 error=... 처럼 나중에 grep·집계하기 쉽다.
// - span은 "지금 무슨 일 안에 있나"이다. Job task 전체를 job{job_id=…} span으로 감싸면,
//   그 안의 모든 로그에 job_id가 자동으로 붙는다 (manager::spawn_job의 .instrument).
// - 레벨 기준: 정상 흐름 info, 실패했지만 계속·재시도 warn, 결과 유실·데이터 이상 error, 관찰용(Probe) debug.
// - RUST_LOG로 거른다. 기본 "info". Probe까지 보려면 RUST_LOG=info,async_job_lab::probe=debug
// - 비밀번호·로그 원문은 필드에 넣지 않는다 (DATABASE_URL, contains 원문 등).

use std::io::IsTerminal;
use tracing_subscriber::{EnvFilter, fmt::format::Writer, fmt::time::FormatTime};

use crate::clock;

/// 로그 시각도 서비스 기준(KST)으로 찍는다. 기본 타이머는 UTC라 DB의 updated_at과 9시간 어긋나 보인다.
struct KstTimer;

impl FormatTime for KstTimer {
    fn format_time(&self, w: &mut Writer<'_>) -> std::fmt::Result {
        write!(w, "{}", clock::now_kst().format("%H:%M:%S%.3f"))
    }
}

/// main 시작 시 한 번 부른다. 두 번 부르면 panic (전역 subscriber는 하나).
pub fn init() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_timer(KstTimer)
        .with_thread_ids(true) // 2·4주차처럼 어느 worker thread에서 찍혔는지 본다
        .with_target(false) // 모듈 경로는 생략 (span 이름이 맥락을 준다)
        // compose는 tty 없이 실행하므로 색상 코드를 끈다 (docker compose logs를 grep하기 쉽게)
        .with_ansi(std::io::stdout().is_terminal())
        .init();
}
