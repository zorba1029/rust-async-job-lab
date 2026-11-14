# syntax=docker/dockerfile:1
# 11주차: 실행 이미지 (multi-stage)
#   1단계 builder: Rust 도구가 다 있는 큰 이미지에서 release 바이너리 두 개를 만든다.
#   2단계 runtime: 바이너리만 작은 이미지로 옮긴다. 컴파일러·소스·migrations/는 들어가지 않는다.
#   (migrations/의 SQL은 sqlx::migrate!()가 컴파일할 때 migrate 바이너리 안에 넣는다)

# ---------- 1단계: 빌드 ----------
FROM rust:1-bookworm AS builder
WORKDIR /src

# 빌드에 필요한 것만 복사한다 (.dockerignore가 나머지를 막는다)
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY migrations ./migrations

# --mount=type=cache: 의존성 다운로드(registry)와 컴파일 결과(target)를 빌드 사이에 재사용한다.
#   이 캐시는 이미지 레이어에 남지 않으므로, 결과 바이너리를 /out으로 복사해 둔다.
# --locked: Cargo.lock과 다른 버전을 쓰지 않는다 (개발 때와 같은 의존성)
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bins \
 && mkdir -p /out \
 && cp target/release/async-job-lab target/release/migrate /out/

# ---------- 2단계: 실행 ----------
# 바이너리가 glibc에 동적 링크되므로 builder와 같은 Debian(bookworm)의 slim을 쓴다.
# sqlx에 TLS 기능을 켜지 않았으므로 OpenSSL·ca-certificates는 필요 없다.
FROM debian:bookworm-slim AS runtime

# root가 아닌 사용자로 실행한다
RUN useradd --system --uid 10001 --no-create-home app

COPY --from=builder /out/ /app/
USER app
EXPOSE 3000

# exec 형식(JSON 배열): 셸 없이 앱이 바로 PID 1이 된다 → docker stop의 SIGTERM을 앱이 직접 받는다.
#   셸 형식(CMD /app/async-job-lab)이면 PID 1은 /bin/sh -c이고, sh는 SIGTERM을 앱에 전달하지 않는다.
CMD ["/app/async-job-lab"]
