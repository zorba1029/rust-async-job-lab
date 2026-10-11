// sqlx::migrate!()는 컴파일 시점에 migrations/의 SQL을 바이너리에 포함한다.
// proc macro는 Rust 소스가 바뀔 때만 다시 실행되므로, 새 migration 파일만 추가하면
// 재컴파일이 일어나지 않는다. 디렉터리 변경을 Cargo에 알려 재빌드를 유도한다.
fn main() {
    println!("cargo:rerun-if-changed=migrations");
}
