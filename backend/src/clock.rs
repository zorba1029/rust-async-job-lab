// 서비스 전체의 시각 기준: 한국 표준시(KST, UTC+9). DB에도 KST로 저장한다.
//
// 규칙 (한 곳이라도 어기면 오류 없이 9시간이 어긋난다)
// - 현재 시각은 반드시 now_kst()로 얻는다. chrono::Local::now()는 OS 시간대에 따라 달라지고,
//   Utc::now()를 DB에 바로 넣으면 UTC 값이 들어간다.
// - DB의 DATETIME 컬럼은 시간대 정보가 없는 NaiveDateTime으로 다루며, 값은 항상 KST다.
// - sqlx 세션 time_zone도 '+09:00'이다 (main.rs). sqlx 문서의 경고대로, 이 설정에서는
//   DateTime<Utc>를 DB에 쓰거나 읽으면 9시간이 어긋나므로 NaiveDateTime만 쓴다.
// - MySQL 서버도 --default-time-zone=+09:00 (compose.yaml). mysql CLI에서 NOW()가 KST로 보인다.
// - 한국은 일광절약시간이 없어 +9시간이 항상 맞다.

use chrono::{DateTime, FixedOffset, NaiveDateTime, SubsecRound, Utc};

pub const KST_OFFSET_SECONDS: i32 = 9 * 3600;
/// sqlx 연결 옵션과 MySQL 서버에 넣는 time_zone 값
pub const KST_SESSION_TIME_ZONE: &str = "+09:00";

pub fn kst() -> FixedOffset {
    FixedOffset::east_opt(KST_OFFSET_SECONDS).expect("9시간은 유효한 오프셋")
}

/// 지금 시각(KST). DATETIME(3)과 같게 밀리초까지만 남긴다.
/// (그대로 넣으면 MySQL이 µs 이하를 반올림해서, 메모리 값과 저장된 값이 달라질 수 있다)
pub fn now_kst() -> NaiveDateTime {
    Utc::now()
        .with_timezone(&kst())
        .naive_local()
        .trunc_subsecs(3)
}

/// DB에서 읽은 KST 값에 +09:00을 붙인다 (API 응답용).
pub fn with_kst_offset(naive: NaiveDateTime) -> DateTime<FixedOffset> {
    naive
        .and_local_timezone(kst())
        .single()
        .expect("고정 오프셋은 모호한 시각이 없다")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Timelike;

    #[test]
    fn now_kst_is_nine_hours_ahead_of_utc() {
        let diff = now_kst() - Utc::now().naive_utc();
        let secs = diff.num_seconds();
        assert!((9 * 3600 - 1..=9 * 3600).contains(&secs), "diff = {diff}");
    }

    #[test]
    fn now_kst_keeps_only_milliseconds() {
        assert_eq!(now_kst().nanosecond() % 1_000_000, 0);
    }

    #[test]
    fn offset_is_added_without_changing_the_value() {
        let naive =
            NaiveDateTime::parse_from_str("2026-10-17 11:00:00.123", "%Y-%m-%d %H:%M:%S%.3f")
                .unwrap();
        let with_offset = with_kst_offset(naive);
        assert_eq!(with_offset.to_rfc3339(), "2026-10-17T11:00:00.123+09:00");
        assert_eq!(with_offset.naive_local(), naive);
    }
}
