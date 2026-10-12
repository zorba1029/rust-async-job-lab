// 청크 단위 UTF-8 로그 분석 (계획서 §10 "파일 분석 규칙").
//
// 파일 I/O와 분리된 순수 로직이다. 호출자가 파일에서 읽은 청크를 차례로 feed()에 넘기고,
// 끝나면 finish()로 최종 집계를 받는다. 청크를 어디서 자르든 결과는 같아야 한다.
//
// 규칙
// - 행 구분자는 '\n'이다. '\r'은 행 내용의 일부로 남는다 (CRLF 파일도 행 수는 같다).
// - 마지막 행에 '\n'이 없어도 한 행으로 센다. 빈 입력은 0행이다.
//   입력이 '\n'으로 끝나면 그 뒤에 빈 행을 하나 더 세지 않는다.
// - 포함 여부는 대소문자를 구분한다. 한 행에 여러 번 나와도 1로 센다.
// - 각 행은 유효한 UTF-8이어야 한다. 아니면 InvalidUtf8로 실패한다.
// - 행 길이('\n' 제외 바이트 수)가 max_line_bytes를 넘으면 LineTooLong으로 실패한다.
//   '\n'을 만나기 전이라도 넘는 즉시 실패해야 메모리 사용이 행 길이 한도로 묶인다.
// - 빈 검색 문자열은 new()에서 거절한다.
// - feed()가 Err를 반환하면 호출자는 더 이상 feed()/finish()를 호출하지 않는다.

// 아직 HTTP 경로에 연결하지 않아 테스트 밖에서는 쓰이지 않는다. 연결하면 이 줄을 지운다.
#![allow(dead_code)]
use std::fmt;

/// jobs 테이블의 진행 checkpoint 컬럼과 같은 구성이다.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub bytes_read: u64,
    pub lines_scanned: u64,
    pub matching_lines: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnalyzeError {
    EmptyPattern,
    /// line은 1부터 시작하는 행 번호
    InvalidUtf8 { line: u64 },
    LineTooLong { line: u64, max_bytes: usize },
}

impl AnalyzeError {
    /// jobs.error_code에 저장할 기계용 코드
    pub fn code(&self) -> &'static str {
        match self {
            AnalyzeError::EmptyPattern => "empty_pattern",
            AnalyzeError::InvalidUtf8 { .. } => "invalid_utf8",
            AnalyzeError::LineTooLong { .. } => "line_too_long",
        }
    }
}

// 메시지에는 행 내용이나 파일 경로를 넣지 않는다 (계획서 §2: 로그 원문은 tracing 필드에 넣지 않는다).
impl fmt::Display for AnalyzeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AnalyzeError::EmptyPattern => write!(f, "search pattern is empty"),
            AnalyzeError::InvalidUtf8 { line } => write!(f, "line {line} is not valid UTF-8"),
            AnalyzeError::LineTooLong { line, max_bytes } => {
                write!(f, "line {line} exceeds {max_bytes} bytes")
            }
        }
    }
}

impl std::error::Error for AnalyzeError {}

pub struct LineAnalyzer {
    pattern: String,
    max_line_bytes: usize,
    /// 아직 '\n'을 만나지 못한 마지막 행의 바이트 (이전 청크들에서 넘어온 것)
    pending: Vec<u8>,
    stats: Stats,
}

impl LineAnalyzer {
    pub fn new(pattern: &str, max_line_bytes: usize) -> Result<Self, AnalyzeError> {
        if pattern.is_empty() {
            return Err(AnalyzeError::EmptyPattern);
        }
        Ok(Self {
            pattern: pattern.to_owned(),
            max_line_bytes,
            pending: Vec::new(),
            stats: Stats::default(),
        })
    }

    /// 지금까지의 진행량. 아직 '\n'을 만나지 못한 마지막 행은 lines_scanned에 들어가지 않는다.
    /// (6주차 진행 checkpoint에서 쓴다)
    pub fn stats(&self) -> Stats {
        self.stats
    }

    fn complete_line(&mut self, line: &[u8]) -> Result<(), AnalyzeError> {
        if line.len() > self.max_line_bytes {
            return Err(AnalyzeError::LineTooLong {
                line: self.stats.lines_scanned + 1,
                max_bytes: self.max_line_bytes,
            })
        }
        
        let utf8_line = match std::str::from_utf8(line) {
            Ok(utf8_line) => utf8_line,
            Err(_) => return Err(AnalyzeError::InvalidUtf8 { 
                line: self.stats.lines_scanned + 1
            })
        };
        
        self.stats.lines_scanned += 1;

        if utf8_line.contains(&self.pattern) {
            self.stats.matching_lines += 1;
        }

        Ok(())
    }

    pub fn feed(&mut self, chunk: &[u8]) -> Result<(), AnalyzeError> {
        // chunk를 '\n'마다 잘라 완성된 행을 처리한다.
        // - line: 이번 행('\n' 앞), rest: 아직 '\n'을 찾아보지 않은 나머지 입력.
        //   둘 다 chunk를 빌린 슬라이스라 복사가 없다. 한 변수로 두 역할을 하면 행이나 나머지 입력을 잃는다.
        // - 첫 행만 이전 청크에서 넘어온 pending과 합쳐진다.
        // - 마지막 '\n' 뒤에 남은 바이트는 pending에 보관하고, 행 길이 한도를 넘으면 즉시 실패한다.
        //
        // 왜 안전한가:
        // - 청크 경계는 "가"(EA B0 80)의 한가운데를 자를 수 있지만, UTF-8 검사는 완성된 행 단위로만 한다.
        //   UTF-8의 멀티바이트 문자는 모든 바이트가 1로 시작(0x80 이상)하므로 0x0A는 문자 안에
        //   나타날 수 없다. 따라서 '\n'에서 자른 행은 항상 온전한 문자로만 이루어진다. (UTF-16에서는 성립하지 않음)
        // - 포함 검사도 완성된 행에만 하므로, 검색 문자열이 청크 경계에 걸쳐도 pending으로 이어 붙인 뒤 매칭된다.
        // - pending이 비어 있으면(청크의 첫 행이 아니거나 이전 조각이 없으면) chunk 슬라이스를 그대로 검사한다.
        //   새 Vec 할당은 청크당 최대 1번(첫 행)이다.
        self.stats.bytes_read += chunk.len() as u64;

        let mut rest = chunk;
        while let Some(pos) = rest.iter().position(|&b| b == b'\n') {
            let line = &rest[..pos];
            rest = &rest[pos+1..];
            // pending이 비어 있으면 chunk 슬라이스를 복사 없이 그대로 검사한다.
            if self.pending.is_empty() {
                self.complete_line(&line)?;
            } else {
                let log_line = [&self.pending, &line[..]].concat(); 
                self.pending.clear();
                self.complete_line(&log_line)?;
            }
        }

        self.pending.extend_from_slice(&rest[..]);

        if self.pending.len() > self.max_line_bytes {
            return Err(AnalyzeError::LineTooLong { 
                line: self.stats.lines_scanned + 1,
                max_bytes: self.max_line_bytes, 
            });
        }

        Ok(())
    }

    pub fn finish(mut self) -> Result<Stats, AnalyzeError> {
        // pending에 남은 바이트는 '\n' 없는 마지막 행이다. 비어 있으면 행을 더 세지 않는다.
        // mem::take로 pending을 빈 Vec과 맞바꿔 꺼낸다 (&self.pending을 빌린 채 &mut self를 쓸 수 없다).
        //
        // self(값)를 받으므로 호출하면 analyzer가 move된다. finish 뒤에 feed를 부르는 코드는
        // 컴파일되지 않는다(E0382). "마지막 호출"을 런타임 검사가 아니라 타입으로 강제한다.
        if self.pending.len() > 0 {
            let line = std::mem::take(&mut self.pending);
            self.complete_line(&line)?;
        }
        Ok(self.stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: usize = 1024;

    fn stats(bytes_read: usize, lines_scanned: u64, matching_lines: u64) -> Stats {
        Stats {
            bytes_read: bytes_read as u64,
            lines_scanned,
            matching_lines,
        }
    }

    /// input을 chunk_size 바이트씩 잘라 feed한 뒤 finish한다.
    fn run(input: &[u8], pattern: &str, max_line_bytes: usize, chunk_size: usize) -> Result<Stats, AnalyzeError> {
        let mut analyzer = LineAnalyzer::new(pattern, max_line_bytes)?;
        for chunk in input.chunks(chunk_size) {
            analyzer.feed(chunk)?;
        }
        analyzer.finish()
    }

    /// 청크 크기를 1바이트부터 입력 전체까지 바꿔 가며 모두 같은 결과인지 확인한다.
    /// 청크 경계가 행 중간, '\n' 앞뒤, 멀티바이트 문자 중간에 오는 경우를 모두 지난다.
    fn run_all_chunk_sizes(input: &[u8], pattern: &str, max_line_bytes: usize) -> Result<Stats, AnalyzeError> {
        let whole = run(input, pattern, max_line_bytes, input.len().max(1));
        for size in 1..=input.len().max(1) {
            assert_eq!(run(input, pattern, max_line_bytes, size), whole, "chunk_size={size}");
        }
        whole
    }

    // 행 세기

    #[test]
    fn empty_input_has_no_lines() {
        assert_eq!(run_all_chunk_sizes(b"", "E", MAX), Ok(stats(0, 0, 0)));
    }

    #[test]
    fn counts_lines_ending_with_newline() {
        assert_eq!(run_all_chunk_sizes(b"a\nb\n", "E", MAX), Ok(stats(4, 2, 0)));
    }

    #[test]
    fn last_line_without_newline_counts() {
        assert_eq!(run_all_chunk_sizes(b"a\nb", "E", MAX), Ok(stats(3, 2, 0)));
    }

    #[test]
    fn newlines_only_are_empty_lines() {
        assert_eq!(run_all_chunk_sizes(b"\n", "E", MAX), Ok(stats(1, 1, 0)));
        assert_eq!(run_all_chunk_sizes(b"\n\n", "E", MAX), Ok(stats(2, 2, 0)));
    }

    #[test]
    fn crlf_lines_are_split_on_newline() {
        assert_eq!(run_all_chunk_sizes(b"a\r\nb\r\n", "b", MAX), Ok(stats(6, 2, 1)));
    }

    // 포함 검사

    #[test]
    fn counts_matching_lines() {
        let input = b"ERROR one\nok\nERROR two";
        assert_eq!(run_all_chunk_sizes(input, "ERROR", MAX), Ok(stats(input.len(), 3, 2)));
    }

    #[test]
    fn match_is_case_sensitive() {
        let input = b"error\nError\nERROR\n";
        assert_eq!(run_all_chunk_sizes(input, "ERROR", MAX), Ok(stats(input.len(), 3, 1)));
    }

    #[test]
    fn multiple_matches_in_one_line_count_once() {
        let input = b"ERROR ERROR\n";
        assert_eq!(run_all_chunk_sizes(input, "ERROR", MAX), Ok(stats(input.len(), 1, 1)));
    }

    #[test]
    fn multibyte_text_split_across_chunks() {
        let input = "가나다\n에러 발생\n정상\n".as_bytes();
        assert_eq!(run_all_chunk_sizes(input, "에러", MAX), Ok(stats(input.len(), 3, 1)));
    }

    #[test]
    fn empty_pattern_is_rejected() {
        assert_eq!(LineAnalyzer::new("", MAX).err(), Some(AnalyzeError::EmptyPattern));
    }

    // UTF-8

    #[test]
    fn invalid_utf8_reports_line_number() {
        assert_eq!(
            run_all_chunk_sizes(b"ok\n\xff\nok\n", "E", MAX),
            Err(AnalyzeError::InvalidUtf8 { line: 2 })
        );
    }

    #[test]
    fn truncated_utf8_at_end_of_input_is_invalid() {
        // "가" = EA B0 80. 마지막 바이트가 잘린 채 입력이 끝난다.
        assert_eq!(
            run_all_chunk_sizes(b"ok\n\xEA\xB0", "E", MAX),
            Err(AnalyzeError::InvalidUtf8 { line: 2 })
        );
    }

    // 행 길이 한도

    #[test]
    fn line_at_limit_is_ok() {
        assert_eq!(run_all_chunk_sizes(b"12345678\nx", "x", 8), Ok(stats(10, 2, 1)));
    }

    #[test]
    fn line_over_limit_fails() {
        assert_eq!(
            run_all_chunk_sizes(b"ok\n123456789\nok\n", "E", 8),
            Err(AnalyzeError::LineTooLong { line: 2, max_bytes: 8 })
        );
    }

    #[test]
    fn last_line_over_limit_fails() {
        assert_eq!(
            run_all_chunk_sizes(b"123456789", "E", 8),
            Err(AnalyzeError::LineTooLong { line: 1, max_bytes: 8 })
        );
    }

    #[test]
    fn long_line_fails_before_newline_arrives() {
        // '\n' 없이 계속 들어오는 행은 한도를 넘는 순간 feed에서 실패해야 한다.
        let mut analyzer = LineAnalyzer::new("E", 8).unwrap();
        assert_eq!(analyzer.feed(b"1234"), Ok(()));
        assert_eq!(analyzer.feed(b"5678"), Ok(()));
        assert_eq!(analyzer.feed(b"9"), Err(AnalyzeError::LineTooLong { line: 1, max_bytes: 8 }));
    }

    // 진행량

    #[test]
    fn stats_reports_progress_before_finish() {
        let mut analyzer = LineAnalyzer::new("ERROR", MAX).unwrap();
        analyzer.feed(b"ERROR a\nok\nERR").unwrap();
        // 아직 '\n'을 만나지 못한 "ERR"는 행으로 세지 않는다.
        assert_eq!(analyzer.stats(), stats(14, 2, 1));
    }
}
