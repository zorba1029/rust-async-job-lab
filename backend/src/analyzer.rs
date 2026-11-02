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

use crate::probe::Probe;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::sync::watch;

/// jobs 테이블의 진행 checkpoint 컬럼과 같은 구성이다.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct Stats {
    pub bytes_read: u64,
    pub lines_scanned: u64,
    pub matching_lines: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnalyzeError {
    EmptyPattern,
    /// line은 1부터 시작하는 행 번호
    InvalidUtf8 {
        line: u64,
    },
    LineTooLong {
        line: u64,
        max_bytes: usize,
    },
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

//-- "AnalyzeError는 Rust 표준 에러 타입이다"라고 선언.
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
    /// (6주차: analyze_file이 청크마다 이 값을 progress 채널에 알린다)
    pub fn stats(&self) -> Stats {
        self.stats
    }

    fn complete_line(&mut self, line: &[u8]) -> Result<(), AnalyzeError> {
        if line.len() > self.max_line_bytes {
            return Err(AnalyzeError::LineTooLong {
                line: self.stats.lines_scanned + 1,
                max_bytes: self.max_line_bytes,
            });
        }

        let utf8_line = match std::str::from_utf8(line) {
            Ok(utf8_line) => utf8_line,
            Err(_) => {
                return Err(AnalyzeError::InvalidUtf8 {
                    line: self.stats.lines_scanned + 1,
                });
            }
        };

        self.stats.lines_scanned += 1;

        if utf8_line.contains(&self.pattern) {
            self.stats.matching_lines += 1;
        }

        Ok(())
    }

    //-- feed() --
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
    pub fn feed(&mut self, chunk: &[u8]) -> Result<(), AnalyzeError> {
        self.stats.bytes_read += chunk.len() as u64;

        let mut rest = chunk;
        while let Some(pos) = rest.iter().position(|&b| b == b'\n') {
            let line = &rest[..pos];
            rest = &rest[pos + 1..];
            //-- pending이 비어 있으면 chunk 슬라이스를 복사 없이 그대로 검사한다.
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

    // pending에 남은 바이트는 '\n' 없는 마지막 행이다. 비어 있으면 행을 더 세지 않는다.
    // mem::take로 pending을 빈 Vec과 맞바꿔 꺼낸다 (&self.pending을 빌린 채 &mut self를 쓸 수 없다).
    //
    // self(값)를 받으므로 호출하면 analyzer가 move된다. finish 뒤에 feed를 부르는 코드는
    // 컴파일되지 않는다(E0382). "마지막 호출"을 런타임 검사가 아니라 타입으로 강제한다.
    pub fn finish(mut self) -> Result<Stats, AnalyzeError> {
        if self.pending.len() > 0 {
            let line = std::mem::take(&mut self.pending);
            self.complete_line(&line)?;
        }
        Ok(self.stats)
    }
}

// ---------------------------------------------------------------------------
// 파일 읽기 (2-3)
//
// 입력 파일은 INPUT_DIR(compose: ./backend/fixtures → /data/input, read-only) 아래에 있다.
// 요청은 그 디렉터리 기준 상대 경로(input_key, 예: "sample.log")만 받는다.
// ---------------------------------------------------------------------------

/// 파일 읽기 한 번에 넘기는 기본 크기
pub const DEFAULT_CHUNK_BYTES: usize = 64 * 1024;
/// 기본 행 길이 한도 ('\n' 제외)
pub const DEFAULT_MAX_LINE_BYTES: usize = 64 * 1024;

/// 파일 분석 설정. 기본값이 실제 사용할 값이고, 실험과 테스트에서는 필요한 필드만 바꿔 쓴다.
///   AnalyzeOptions { chunk_bytes: 4, ..Default::default() }
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnalyzeOptions {
    /// 행 길이 한도 ('\n' 제외)
    pub max_line_bytes: usize,
    /// 파일 읽기 한 번에 넘기는 크기
    pub chunk_bytes: usize,
    /// 청크 하나를 처리할 때마다 쉬는 시간. 실습용이며 기본은 0(지연 없음)
    pub chunk_delay: Duration,
}

impl Default for AnalyzeOptions {
    fn default() -> Self {
        Self {
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            chunk_bytes: DEFAULT_CHUNK_BYTES,
            chunk_delay: Duration::ZERO,
        }
    }
}

#[derive(Debug)]
pub enum AnalyzeFileError {
    /// input_key가 입력 디렉터리 밖을 가리키거나 형식이 잘못됨
    InvalidPath,
    /// 파일 열기·읽기 실패 (NotFound 포함)
    Io(std::io::Error),
    /// 내용 분석 실패 (InvalidUtf8, LineTooLong 등)
    Analyze(AnalyzeError),
}

impl AnalyzeFileError {
    /// jobs.error_code에 저장할 기계용 코드
    pub fn code(&self) -> &'static str {
        match self {
            AnalyzeFileError::InvalidPath => "invalid_path",
            AnalyzeFileError::Io(e) if e.kind() == std::io::ErrorKind::NotFound => "input_missing",
            AnalyzeFileError::Io(_) => "io_error",
            AnalyzeFileError::Analyze(e) => e.code(),
        }
    }
}

// 메시지에 경로나 행 내용을 넣지 않는다.
impl fmt::Display for AnalyzeFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AnalyzeFileError::InvalidPath => write!(f, "input path is not allowed"),
            AnalyzeFileError::Io(e) => write!(f, "cannot read input: {}", e.kind()),
            AnalyzeFileError::Analyze(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for AnalyzeFileError {}

// `?`로 하위 오류를 AnalyzeFileError로 바꿀 수 있게 한다.
impl From<std::io::Error> for AnalyzeFileError {
    fn from(e: std::io::Error) -> Self {
        AnalyzeFileError::Io(e)
    }
}

impl From<AnalyzeError> for AnalyzeFileError {
    fn from(e: AnalyzeError) -> Self {
        AnalyzeFileError::Analyze(e)
    }
}

/// 입력 디렉터리 기준 상대 경로를 검증하고 실제 경로를 만든다. 파일 시스템은 보지 않는다.
// - 허용 목록 방식: 일반 이름(Component::Normal)만 허용하고 그 밖의 조각(RootDir, ParentDir, CurDir,
//   Windows Prefix 등)은 종류를 따지지 않고 거절한다. 거절 목록 방식은 빠뜨린 종류가 그대로 통과한다.
// - 빈 문자열은 조각이 하나도 없어 루프를 지나치므로, Normal이 1개 이상인지 따로 확인한다.
// - 절대 경로를 막는 이유: Path::join은 인자가 절대 경로면 기준 경로를 버린다.
//   input_dir.join("/etc/passwd") == "/etc/passwd"
// - 글자만 검사하므로 입력 디렉터리 안의 심볼릭 링크가 밖을 가리키는 경우는 막지 못한다.
//   입력 디렉터리는 read-only로 직접 관리하므로 지금은 범위 밖으로 둔다.
pub fn resolve_input_path(input_dir: &Path, input_key: &str) -> Result<PathBuf, AnalyzeFileError> {
    let mut normal_count = 0;
    for comp in Path::new(input_key).components() {
        match comp {
            Component::Normal(_) => normal_count += 1,
            //-- i.e. Component::RootDir | Component:: ParentDir | Component::CurDir
            _ => return Err(AnalyzeFileError::InvalidPath),
        }
    }

    if normal_count == 0 {
        return Err(AnalyzeFileError::InvalidPath);
    }
    Ok(input_dir.join(input_key))
}

/// 파일을 chunk_bytes씩 읽어 LineAnalyzer에 넘기고 최종 집계를 반환한다.
/// 파일 전체를 메모리에 올리지 않는다. chunk_bytes는 0보다 커야 한다.
// - 버퍼 하나를 재사용한다. 메모리 사용량은 chunk_bytes + max_line_bytes(pending 상한)에 비례하고
//   파일 크기와는 무관하다. read_to_end는 파일 크기에 비례한다.
// - read는 "최대" 버퍼 크기만큼 읽는다. 파일 중간에서도 적게 읽힐 수 있으므로(부분 읽기)
//   n < chunk_bytes를 끝으로 보면 안 되고, n == 0일 때만 파일 끝이다.
// - 크기 0인 버퍼로 read하면 항상 0이 반환되어 파일 끝으로 착각한다. 그래서 최소 1바이트로 둔다.
// - 일반 파일은 epoll로 기다릴 수 없다. tokio::fs는 open/read를 blocking pool(spawn_blocking)에 넘기므로
//   작은 파일도 매번 Pending이 되고, blocking thread가 끝나면 Waker를 깨운다. 깨어난 task는 비어 있는
//   아무 worker에서 다시 poll되어 Pending과 Ready의 thread가 다를 수 있다. (2-4 Probe 관찰)
// - chunk_delay(실습용)는 feed 뒤에 쉰다. 그래야 쉬는 동안 stats()가 실제 처리량과 같다.
//   tokio::time::sleep은 Pending을 반환해 worker를 놓아 주므로 분석 중에도 /health는 2~3ms였다.
//   0일 때 sleep을 건너뛰는 이유: 타이머 해상도가 1ms라 sleep(0)도 청크마다 최대 약 1ms가 든다
//   (테스트 전체 0.30s → 0.04s).
// - progress(6주차): Some이면 청크를 feed할 때마다 지금까지의 stats()를 알린다. DB에 쓰는 일은
//   이 함수가 하지 않는다 (분석 로직이 DB를 모르게). 받는 쪽(run_job)이 일정 간격으로 마지막 값만 저장한다.
//   watch 채널은 값 하나만 보관하고 덮어쓰므로, 받는 쪽이 느려도 알림이 쌓이지 않는다.
//   /debug/analyze와 테스트는 None을 넘긴다.
pub async fn analyze_file(
    path: &Path,
    pattern: &str,
    options: AnalyzeOptions,
    progress: Option<&watch::Sender<Stats>>,
) -> Result<Stats, AnalyzeFileError> {
    let mut analyzer = LineAnalyzer::new(pattern, options.max_line_bytes)?;
    //-- let mut input_file = tokio::fs::File::open(path).await?;
    let file_fut = tokio::fs::File::open(path);
    //-- let mut input_file =
    //     match Probe::new("file.open", file_fut).await {
    //         Ok(file) => file,
    //         Err(e) => return Err(AnalyzeFileError::Io(e)),
    //     };
    //-- using impl From<std::io::Error> for AnalyzeFileError
    let mut input_file = Probe::new("file.open", file_fut).await?;

    let mut buffer = vec![0u8; options.chunk_bytes.max(1)];
    loop {
        //-- simulate delay
        //-- let n = input_file.read(&mut buffer).await?;
        //-- let n = match Probe::new("file.read", reader_fut).await {
        //     Ok(n) => n,
        //     Err(e) => return Err(AnalyzeFileError::Io(e)),
        // };
        let reader_fut = input_file.read(&mut buffer);
        let n = Probe::new("file.read", reader_fut).await?;

        if n == 0 {
            break;
        }

        analyzer.feed(&buffer[..n])?;

        // TODO(6주차-1): progress가 Some이면 analyzer.stats()를 알린다.
        // - watch::Sender의 send와 send_replace 중 무엇을 쓰나? 받는 쪽(Receiver)이 하나도 없을 때
        //   send는 어떻게 되고, 그게 여기서 왜 문제가 되나? (문서: tokio::sync::watch::Sender::send)
        // - feed 뒤, chunk_delay 앞에 두는 이유는? (위 주석의 "쉬는 동안 stats()가 실제 처리량과 같다")
        // let _ = progress;
        //-- 여기서 원하는 것은 "누가 보든 말든 최신 값을 보관해 둔다"입니다. 
        //   그러니 받는 쪽 유무와 관계없이 항상 저장하는 메서드를 써야 합니다.
        if let Some(progress) = progress {
            progress.send_replace(analyzer.stats());
        }

        if !options.chunk_delay.is_zero() {
            tokio::time::sleep(options.chunk_delay).await;
        }
    }

    Ok(analyzer.finish()?)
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
    fn run(
        input: &[u8],
        pattern: &str,
        max_line_bytes: usize,
        chunk_size: usize,
    ) -> Result<Stats, AnalyzeError> {
        let mut analyzer = LineAnalyzer::new(pattern, max_line_bytes)?;
        for chunk in input.chunks(chunk_size) {
            analyzer.feed(chunk)?;
        }
        analyzer.finish()
    }

    /// 청크 크기를 1바이트부터 입력 전체까지 바꿔 가며 모두 같은 결과인지 확인한다.
    /// 청크 경계가 행 중간, '\n' 앞뒤, 멀티바이트 문자 중간에 오는 경우를 모두 지난다.
    fn run_all_chunk_sizes(
        input: &[u8],
        pattern: &str,
        max_line_bytes: usize,
    ) -> Result<Stats, AnalyzeError> {
        let whole = run(input, pattern, max_line_bytes, input.len().max(1));
        for size in 1..=input.len().max(1) {
            assert_eq!(
                run(input, pattern, max_line_bytes, size),
                whole,
                "chunk_size={size}"
            );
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
        assert_eq!(
            run_all_chunk_sizes(b"a\r\nb\r\n", "b", MAX),
            Ok(stats(6, 2, 1))
        );
    }

    // 포함 검사

    #[test]
    fn counts_matching_lines() {
        let input = b"ERROR one\nok\nERROR two";
        assert_eq!(
            run_all_chunk_sizes(input, "ERROR", MAX),
            Ok(stats(input.len(), 3, 2))
        );
    }

    #[test]
    fn match_is_case_sensitive() {
        let input = b"error\nError\nERROR\n";
        assert_eq!(
            run_all_chunk_sizes(input, "ERROR", MAX),
            Ok(stats(input.len(), 3, 1))
        );
    }

    #[test]
    fn multiple_matches_in_one_line_count_once() {
        let input = b"ERROR ERROR\n";
        assert_eq!(
            run_all_chunk_sizes(input, "ERROR", MAX),
            Ok(stats(input.len(), 1, 1))
        );
    }

    #[test]
    fn multibyte_text_split_across_chunks() {
        let input = "가나다\n에러 발생\n정상\n".as_bytes();
        assert_eq!(
            run_all_chunk_sizes(input, "에러", MAX),
            Ok(stats(input.len(), 3, 1))
        );
    }

    #[test]
    fn empty_pattern_is_rejected() {
        assert_eq!(
            LineAnalyzer::new("", MAX).err(),
            Some(AnalyzeError::EmptyPattern)
        );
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
        assert_eq!(
            run_all_chunk_sizes(b"12345678\nx", "x", 8),
            Ok(stats(10, 2, 1))
        );
    }

    #[test]
    fn line_over_limit_fails() {
        assert_eq!(
            run_all_chunk_sizes(b"ok\n123456789\nok\n", "E", 8),
            Err(AnalyzeError::LineTooLong {
                line: 2,
                max_bytes: 8
            })
        );
    }

    #[test]
    fn last_line_over_limit_fails() {
        assert_eq!(
            run_all_chunk_sizes(b"123456789", "E", 8),
            Err(AnalyzeError::LineTooLong {
                line: 1,
                max_bytes: 8
            })
        );
    }

    #[test]
    fn long_line_fails_before_newline_arrives() {
        // '\n' 없이 계속 들어오는 행은 한도를 넘는 순간 feed에서 실패해야 한다.
        let mut analyzer = LineAnalyzer::new("E", 8).unwrap();
        assert_eq!(analyzer.feed(b"1234"), Ok(()));
        assert_eq!(analyzer.feed(b"5678"), Ok(()));
        assert_eq!(
            analyzer.feed(b"9"),
            Err(AnalyzeError::LineTooLong {
                line: 1,
                max_bytes: 8
            })
        );
    }

    // 진행량

    #[test]
    fn stats_reports_progress_before_finish() {
        let mut analyzer = LineAnalyzer::new("ERROR", MAX).unwrap();
        analyzer.feed(b"ERROR a\nok\nERR").unwrap();
        // 아직 '\n'을 만나지 못한 "ERR"는 행으로 세지 않는다.
        assert_eq!(analyzer.stats(), stats(14, 2, 1));
    }

    // 파일 경로 검증 (2-3)

    #[test]
    fn resolves_plain_and_nested_names() {
        let dir = Path::new("/data/input");
        assert_eq!(
            resolve_input_path(dir, "sample.log").unwrap(),
            dir.join("sample.log")
        );
        assert_eq!(
            resolve_input_path(dir, "logs/app.log").unwrap(),
            dir.join("logs/app.log")
        );
    }

    #[test]
    fn rejects_paths_outside_input_dir() {
        let dir = Path::new("/data/input");
        for key in [
            "",
            ".",
            "../etc/passwd",
            "logs/../../secret",
            "/etc/passwd",
            "./sample.log",
        ] {
            assert!(
                matches!(
                    resolve_input_path(dir, key),
                    Err(AnalyzeFileError::InvalidPath)
                ),
                "input_key={key:?} should be rejected"
            );
        }
    }

    // 파일 읽기 (2-3)

    /// 테스트마다 별도의 임시 파일을 만든다. 같은 이름이 겹치지 않도록 프로세스 ID를 붙인다.
    fn temp_file(name: &str, contents: &[u8]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("async-job-lab-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    /// 테스트용 설정: 행 길이 한도는 MAX, 청크 크기만 바꾼다.
    fn options(chunk_bytes: usize) -> AnalyzeOptions {
        AnalyzeOptions {
            max_line_bytes: MAX,
            chunk_bytes,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn analyzes_file_with_any_chunk_size() {
        let contents = "INFO 시작\nERROR 실패 하나\nWARN 느림\nERROR 실패 둘".as_bytes();
        let path = temp_file("mixed.log", contents);
        // 청크 크기가 바뀌어도 결과는 같아야 한다 (1바이트, 문자 중간에서 잘리는 크기, 기본값)
        for chunk_bytes in [1, 2, 5, DEFAULT_CHUNK_BYTES] {
            let result = analyze_file(&path, "ERROR", options(chunk_bytes), None).await;
            assert_eq!(
                result.unwrap(),
                stats(contents.len(), 4, 2),
                "chunk_bytes={chunk_bytes}"
            );
        }
    }

    #[tokio::test]
    async fn empty_file_has_no_lines() {
        let path = temp_file("empty.log", b"");
        assert_eq!(
            analyze_file(&path, "E", options(4), None).await.unwrap(),
            stats(0, 0, 0)
        );
    }

    #[tokio::test]
    async fn missing_file_is_input_missing() {
        let path = std::env::temp_dir().join("async-job-lab-test-does-not-exist.log");
        let err = analyze_file(&path, "E", options(4), None).await.unwrap_err();
        assert_eq!(err.code(), "input_missing");
    }

    #[tokio::test]
    async fn invalid_utf8_file_fails_with_line_number() {
        let path = temp_file("invalid.log", b"ok\n\xff\nok\n");
        let err = analyze_file(&path, "E", options(2), None).await.unwrap_err();
        assert!(
            matches!(
                err,
                AnalyzeFileError::Analyze(AnalyzeError::InvalidUtf8 { line: 2 })
            ),
            "got {err:?}"
        );
        assert_eq!(err.code(), "invalid_utf8");
    }

    #[tokio::test]
    async fn empty_pattern_fails_before_opening_file() {
        let path = std::env::temp_dir().join("async-job-lab-test-does-not-exist.log");
        let err = analyze_file(&path, "", options(4), None).await.unwrap_err();
        assert_eq!(err.code(), "empty_pattern");
    }

    #[tokio::test]
    async fn chunk_delay_slows_down_but_keeps_result() {
        let contents = b"ERROR a\nok\nERROR b\n"; // 19바이트
        let path = temp_file("delay.log", contents);
        let delayed = AnalyzeOptions {
            chunk_delay: Duration::from_millis(5),
            ..options(4)
        };
        let started = std::time::Instant::now();
        let result = analyze_file(&path, "ERROR", delayed, None).await.unwrap();
        assert_eq!(result, stats(contents.len(), 3, 2));
        // 19바이트를 4바이트씩 읽으면 청크 5개 → 최소 5 × 5ms
        assert!(
            started.elapsed() >= Duration::from_millis(25),
            "elapsed {:?}: chunk_delay was not applied",
            started.elapsed()
        );
    }

    // 6주차: TODO(6주차-1)을 구현하기 전에는 실패한다.
    #[tokio::test]
    async fn reports_progress_after_each_chunk() {
        let contents = b"ERROR a\nok\nERROR b\n"; // 19바이트, '\n'으로 끝남
        let path = temp_file("progress.log", contents);
        let (tx, mut rx) = watch::channel(Stats::default());
        let result = analyze_file(&path, "ERROR", options(4), Some(&tx))
            .await
            .unwrap();
        // 알림이 있었고, 마지막 알림은 최종 결과와 같다 ('\n'으로 끝나 finish가 더할 행이 없다)
        assert!(rx.has_changed().unwrap(), "progress was never sent");
        assert_eq!(*rx.borrow_and_update(), result);
    }

    #[tokio::test]
    async fn progress_without_receiver_does_not_fail() {
        // 받는 쪽이 이미 사라져도 분석은 끝까지 간다
        let path = temp_file("progress-no-rx.log", b"ERROR a\nok\n");
        let (tx, rx) = watch::channel(Stats::default());
        drop(rx);
        let result = analyze_file(&path, "ERROR", options(2), Some(&tx)).await;
        assert_eq!(result.unwrap(), stats(11, 2, 1));
        assert_eq!(*tx.borrow(), stats(11, 2, 1), "last progress was not kept");
    }
}
