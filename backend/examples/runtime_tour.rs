// Part II(5~13절)의 runtime 구조를 실제 tokio로 관찰하는 예제. poll_chain.rs의 후속편.
// 문서: docs/rust-async-tokio-v2.docx Part II "사례" 절들
//
// 실행 (repo root에서):
//   cargo run --manifest-path backend/Cargo.toml --example runtime_tour          # 전체
//   cargo run --manifest-path backend/Cargo.toml --example runtime_tour -- 7     # 시나리오 7만
//
// 시나리오 (괄호 = 문서의 절)
//   1. (5)  #[tokio::main] = runtime + block_on: 최상위 future는 main 스레드, spawn한 task는 worker
//   2. (7)  task 크기: .await를 건너 사는 변수가 상태머신 크기가 된다
//   3. (8)  work stealing: 바쁜 worker의 local queue에서 다른 worker가 훔쳐 간다
//   4. (9)  LIFO slot: 방금 spawn한 task가 먼저 실행된다
//   5. (10) global queue: runtime 밖에서 spawn하면 global(inject) queue로 간다
//   6. (11) reactor: 소켓 I/O는 OS가 알리고, wake()는 driver를 돌던 worker가 부른다
//   7. (12) task 하나의 여정: 생성 → poll → Pending → wake → 다른 worker에서 Ready
//   8. (13) 연결마다 task: worker 2개로 연결 200개
//   9. (13) block하면: 한 task가 worker를 붙잡으면 같은 worker의 다른 task가 밀린다
//
// 출력 순서는 thread 스케줄에 따라 실행마다 조금씩 다를 수 있다.

use std::{
    future::Future,
    io::Write as _,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    runtime::{Builder, Runtime},
};

// ---------------------------------------------------------------------------
// 공통 도구
// ---------------------------------------------------------------------------

static T0: OnceLock<Instant> = OnceLock::new();

/// 프로그램 시작부터 지난 시간(ms). 로그 앞에 붙인다.
fn ms() -> u128 {
    T0.get_or_init(Instant::now).elapsed().as_millis()
}

fn tname() -> String {
    thread::current().name().unwrap_or("?").to_string()
}

/// worker 이름을 worker-0, worker-1, …로 붙인 multi_thread runtime.
/// (blocking pool 스레드도 같은 이름 함수를 쓰지만 이 예제에서는 blocking pool을 쓰지 않는다)
fn runtime(workers: usize) -> Runtime {
    let n = Arc::new(AtomicUsize::new(0));
    Builder::new_multi_thread()
        .worker_threads(workers)
        .thread_name_fn(move || format!("worker-{}", n.fetch_add(1, Ordering::SeqCst)))
        .enable_all()
        .build()
        .unwrap()
}

fn task_id() -> String {
    tokio::task::try_id().map_or("-".into(), |id| format!("task{id}"))
}

// Watch: poll_chain.rs의 Trace에 두 가지를 더했다.
//   - 매 poll마다 task id와 thread 이름을 찍는다.
//   - 받은 waker를 "누가 wake()를 불렀는지" 찍는 SpyWaker로 감싸서 내려보낸다.
//     (4-5의 규칙 "cx를 그대로 넘긴다"를 어기는 것처럼 보이지만, 원래 waker로 그대로 전달하므로 안전하다)
struct Watch<F> {
    label: &'static str,
    inner: Pin<Box<F>>,
    polls: usize,
}

fn watch<F: Future>(label: &'static str, f: F) -> Watch<F> {
    Watch {
        label,
        inner: Box::pin(f),
        polls: 0,
    }
}

struct SpyWaker {
    label: &'static str,
    inner: Waker,
}

impl Wake for SpyWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        println!(
            "{:>5}ms        ⏰ {} 의 wake() 호출됨  (부른 thread={})",
            ms(),
            self.label,
            tname()
        );
        self.inner.wake_by_ref(); // 진짜 waker로 전달: task를 run queue에 넣는다
    }
}

impl<F: Future> Future for Watch<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let me = self.get_mut();
        me.polls += 1;
        let spy = Waker::from(Arc::new(SpyWaker {
            label: me.label,
            inner: cx.waker().clone(),
        }));
        let mut spy_cx = Context::from_waker(&spy);
        let r = me.inner.as_mut().poll(&mut spy_cx);
        println!(
            "{:>5}ms  poll #{} {:<10} {:<7} thread={:<9} → {}",
            ms(),
            me.polls,
            me.label,
            task_id(),
            tname(),
            if r.is_ready() { "Ready" } else { "Pending" }
        );
        r
    }
}

// ---------------------------------------------------------------------------
// 1. (5절) #[tokio::main]이 만드는 것
// ---------------------------------------------------------------------------

fn scenario1() {
    println!("\n===== 1. #[tokio::main] = runtime 만들기 + block_on =====");
    println!("main 함수의 thread = {}", tname());
    // #[tokio::main] async fn main() { 본문 } 은 대략 이것이다.
    let rt = runtime(2);
    rt.block_on(async {
        println!(
            "block_on의 최상위 future   thread={:<9} {}",
            tname(),
            task_id()
        );
        let h = tokio::spawn(async { (tname(), task_id()) });
        let (t, id) = h.await.unwrap();
        println!("tokio::spawn 한 task       thread={t:<9} {id}");
    });
    // 최상위 future는 block_on을 부른 main 스레드가 poll하고, task로 등록되지 않는다(task id 없음).
    // spawn한 future만 task가 되어 worker가 poll한다.
}

// ---------------------------------------------------------------------------
// 2. (7절) task 크기 = 관리 헤더 + 상태머신 크기
// ---------------------------------------------------------------------------

async fn small() -> usize {
    let n = 1usize;
    tokio::task::yield_now().await; // await 지점 하나
    n
}

async fn big_on_stack() -> usize {
    let buf = [7u8; 64 * 1024]; // .await를 건너 산다 → 상태머신 필드가 된다
    tokio::task::yield_now().await;
    buf.iter().map(|&b| b as usize).sum()
}

async fn big_boxed() -> usize {
    let buf = vec![7u8; 64 * 1024]; // 힙에 두고 상태머신에는 Vec(포인터·길이·용량)만
    tokio::task::yield_now().await;
    buf.iter().map(|&b| b as usize).sum()
}

async fn big_not_across_await() -> usize {
    let s = {
        let buf = [7u8; 64 * 1024]; // .await 전에 쓰고 버린다 → 상태머신 필드가 아니다
        buf.iter().map(|&b| b as usize).sum::<usize>()
    };
    tokio::task::yield_now().await;
    s
}

fn scenario2() {
    println!("\n===== 2. task 크기: .await를 건너 사는 변수가 상태머신이 된다 =====");
    // async fn을 호출하면 상태머신 값만 생긴다 (lazy). 그 크기를 잰다. 실행은 하지 않는다.
    let rows = [
        ("small()", size_of_val(&small())),
        ("big_on_stack()", size_of_val(&big_on_stack())),
        ("big_boxed()", size_of_val(&big_boxed())),
        (
            "big_not_across_await()",
            size_of_val(&big_not_across_await()),
        ),
    ];
    for (name, size) in rows {
        println!("{name:<24} 상태머신 {size:>6} bytes");
    }
    // spawn하면 이 상태머신 전체가 task 메모리(헤더 + future)로 힙에 옮겨진다.
}

// ---------------------------------------------------------------------------
// 3. (8절) work stealing
// ---------------------------------------------------------------------------

fn scenario3() {
    println!("\n===== 3. work stealing: 바쁜 worker의 queue를 한가한 worker가 가져간다 =====");
    let rt = runtime(2);
    let ran: Arc<Mutex<Vec<(usize, String)>>> = Arc::default();
    let ran2 = ran.clone();
    rt.block_on(async move {
        tokio::spawn(async move {
            let me = tname();
            println!("spawner가 {me}에서 t0~t7을 spawn → 모두 {me}의 local queue(마지막 것은 LIFO slot)로");
            for i in 0..8 {
                let ran = ran2.clone();
                tokio::spawn(async move {
                    ran.lock().unwrap().push((i, tname()));
                });
            }
            // 일부러 worker를 붙잡는다 (async 안의 std sleep = 나쁜 예. 관찰용)
            println!("spawner가 {me}를 200ms 붙잡음 (thread::sleep)");
            thread::sleep(Duration::from_millis(200));
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    });
    let mut v = ran.lock().unwrap().clone();
    v.sort();
    for (i, t) in v {
        println!("  t{i} 실행 thread = {t}");
    }
}

// ---------------------------------------------------------------------------
// 4. (9절) LIFO slot
// ---------------------------------------------------------------------------

fn scenario4() {
    println!("\n===== 4. LIFO slot: 방금 spawn한 task가 먼저 =====");
    let rt = runtime(1); // worker 1개: 순서를 결정적으로
    let order: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let o2 = order.clone();
    rt.block_on(async move {
        tokio::spawn(async move {
            for name in ["A", "B", "C"] {
                let o = o2.clone();
                tokio::spawn(async move { o.lock().unwrap().push(name) });
                println!("  spawn {name}");
            }
            println!("  spawner 끝 (A, B, C 중 아무것도 아직 실행 안 됨)");
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    });
    println!("  실행 순서: {:?}", order.lock().unwrap());
    // spawn할 때마다 새 task가 LIFO slot에 들어가고, 원래 slot에 있던 것은 local queue 뒤로 밀린다.
    // spawn A: slot=A / spawn B: slot=B, queue=[A] / spawn C: slot=C, queue=[A, B]
    // → C(slot) 다음 A, B(queue 앞에서부터)
}

// ---------------------------------------------------------------------------
// 5. (10절) global queue
// ---------------------------------------------------------------------------

fn scenario5() {
    println!("\n===== 5. global queue: runtime 밖에서 spawn =====");
    let rt = runtime(1);
    let m = rt.metrics();
    let order: Arc<Mutex<Vec<String>>> = Arc::default();

    let o = order.clone();
    rt.spawn(async move {
        // worker 안에서 spawn → local queue (global depth는 그대로)
        for i in 0..3 {
            let o = o.clone();
            tokio::spawn(async move { o.lock().unwrap().push(format!("local{i}")) });
        }
        println!(
            "{:>5}ms  [worker 안] local0~2 spawn 후 worker를 300ms 붙잡음",
            ms()
        );
        thread::sleep(Duration::from_millis(300));
    });
    thread::sleep(Duration::from_millis(50));
    println!(
        "{:>5}ms  [main 스레드] global queue depth = {}",
        ms(),
        m.global_queue_depth()
    );
    for i in 0..5 {
        let o = order.clone();
        rt.spawn(async move { o.lock().unwrap().push(format!("remote{i}")) });
    }
    println!(
        "{:>5}ms  [main 스레드] remote0~4 spawn 후 global queue depth = {}",
        ms(),
        m.global_queue_depth()
    );
    thread::sleep(Duration::from_millis(400));
    println!("{:>5}ms  실행 순서: {:?}", ms(), order.lock().unwrap());
    println!(
        "{:>5}ms  global queue depth = {}",
        ms(),
        m.global_queue_depth()
    );
}

// ---------------------------------------------------------------------------
// 6. (11절) reactor: 소켓 I/O
// ---------------------------------------------------------------------------

fn scenario6() {
    println!("\n===== 6. reactor: OS가 알리고, worker가 wake()한다 =====");
    let rt = runtime(2);
    // 소켓 쌍: 한쪽은 tokio(reactor에 등록), 다른 쪽은 평범한 std 소켓
    let (std_a, mut std_b) = std::os::unix::net::UnixStream::pair().unwrap();
    std_a.set_nonblocking(true).unwrap();

    let writer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        println!(
            "{:>5}ms  [std 스레드] 소켓에 write (wake()는 부르지 않는다)",
            ms()
        );
        std_b.write_all(b"hello").unwrap();
    });

    rt.block_on(async move {
        let reader = tokio::spawn(async move {
            let mut a = UnixStream::from_std(std_a).unwrap();
            let mut buf = [0u8; 5];
            watch("socket.read", a.read_exact(&mut buf)).await.unwrap();
            String::from_utf8_lossy(&buf).to_string()
        });
        let got = reader.await.unwrap();
        println!("{:>5}ms  읽은 값: {got}", ms());
    });
    writer.join().unwrap();
    // 4-5의 Delay·Remembering은 "작업한 스레드"가 직접 wake()를 불렀다.
    // 진짜 소켓은 쓰는 쪽이 waker를 모른다. OS(kqueue/epoll)가 알리고, driver를 돌던 worker가 wake()를 부른다.
}

// ---------------------------------------------------------------------------
// 7. (12절) task 하나의 여정
// ---------------------------------------------------------------------------

fn scenario7() {
    println!("\n===== 7. task 하나의 여정 (12절 ①~⑪) =====");
    let rt = runtime(4);
    let (std_a, mut std_b) = std::os::unix::net::UnixStream::pair().unwrap();
    std_a.set_nonblocking(true).unwrap();

    rt.block_on(async move {
        // 다른 worker들을 조금씩 바쁘게 하는 배경 task
        for _ in 0..6 {
            tokio::spawn(async {
                for _ in 0..20 {
                    thread::sleep(Duration::from_millis(3)); // 짧게 worker를 붙잡았다가
                    tokio::task::yield_now().await; //          양보한다
                }
            });
        }
        let user = async move {
            println!(
                "{:>5}ms  ③ 첫 poll: fetch_user 시작 {} thread={}",
                ms(),
                task_id(),
                tname()
            );
            let mut a = UnixStream::from_std(std_a).unwrap();
            let mut buf = [0u8; 4];
            watch("fetch_user", a.read_exact(&mut buf)).await.unwrap();
            println!(
                "{:>5}ms  ⑪ 이어서 실행: user={} thread={}",
                ms(),
                String::from_utf8_lossy(&buf),
                tname()
            );
        };
        // block_on의 최상위 future는 main 스레드(runtime 밖)에서 돌므로, 여기서 spawn하면 global queue로 간다.
        println!(
            "{:>5}ms  ① task 생성 (아직 실행 안 됨) → ② run queue(global)로",
            ms()
        );
        let h = tokio::spawn(user);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(80));
            println!("{:>5}ms  ⑧ 데이터 도착 (std 스레드가 소켓에 write)", ms());
            std_b.write_all(b"kim!").unwrap();
        });
        h.await.unwrap();
    });
}

// ---------------------------------------------------------------------------
// 8. (13절) 연결마다 task 하나
// ---------------------------------------------------------------------------

fn scenario8() {
    println!("\n===== 8. 연결 200개 = task 200개, worker는 2개 =====");
    const N: usize = 400;
    let rt = runtime(2);
    let m = rt.metrics();
    rt.block_on(async move {
        let mut clients = Vec::new();
        // "accept 루프": 연결이 생길 때마다 task 하나를 spawn한다 (axum::serve가 하는 일)
        for _ in 0..N {
            // 연결 하나 = 소켓 2개(fd 2개). macOS 기본 fd 한도(ulimit -n)는 256이라
            // 셸에 따라 200쌍(fd 400개)을 다 못 만들 수 있다. 그러면 거기서 멈추고 진행한다.
            let (server, client) = match UnixStream::pair() {
                Ok(pair) => pair,
                Err(e) if e.raw_os_error() == Some(24) => {
                    println!(
                        "fd 한도에 걸려 연결 {}개에서 멈춤 (EMFILE: Too many open files). `ulimit -n`으로 한도 확인",
                        clients.len()
                    );
                    break;
                }
                Err(e) => panic!("{e}"),
            };
            tokio::spawn(async move {
                let mut server = server;
                let mut buf = [0u8; 4];
                // 요청이 올 때까지 잠든다. 상대가 닫히면(EOF) 조용히 끝낸다.
                if server.read_exact(&mut buf).await.is_ok() {
                    let _ = server.write_all(b"pong").await;
                }
            });
            clients.push(client);
        }
        let n = clients.len();
        tokio::time::sleep(Duration::from_millis(50)).await;
        println!(
            "연결 {n}개 대기 중: 살아 있는 task = {}, global queue depth = {}, worker = {}",
            m.num_alive_tasks(),
            m.global_queue_depth(),
            m.num_workers()
        );
        let busy0: Duration = (0..m.num_workers())
            .map(|w| m.worker_total_busy_duration(w))
            .sum();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let busy1: Duration = (0..m.num_workers())
            .map(|w| m.worker_total_busy_duration(w))
            .sum();
        println!(
            "200ms 동안 worker들이 실제로 일한 시간 합계 = {:?} (잠든 task는 CPU를 쓰지 않는다)",
            busy1 - busy0
        );

        let t = Instant::now();
        let mut done = 0;
        for c in clients.iter_mut() {
            c.write_all(b"ping").await.unwrap();
        }
        for c in clients.iter_mut() {
            let mut buf = [0u8; 4];
            c.read_exact(&mut buf).await.unwrap();
            done += (&buf == b"pong") as usize;
        }
        println!("요청 {n}개 → 응답 {done}개, {:?}", t.elapsed());
        tokio::time::sleep(Duration::from_millis(20)).await;
        println!("처리 후 살아 있는 task = {}", m.num_alive_tasks());
    });
}

// ---------------------------------------------------------------------------
// 9. (13절) block하면 같은 worker의 다른 task가 밀린다
// ---------------------------------------------------------------------------

fn scenario9() {
    println!("\n===== 9. block: worker 1개를 300ms 붙잡으면 =====");
    let rt = runtime(1);
    rt.block_on(async {
        let ticker = tokio::spawn(async {
            let mut last = Instant::now();
            for i in 1..=6 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let now = Instant::now();
                println!(
                    "{:>5}ms  tick {i}: 간격 {:>3}ms (기대 50ms)",
                    ms(),
                    (now - last).as_millis()
                );
                last = now;
            }
        });
        tokio::time::sleep(Duration::from_millis(120)).await;
        tokio::spawn(async {
            println!(
                "{:>5}ms  blocker: thread::sleep(300ms) 시작 (worker를 붙잡음)",
                ms()
            );
            thread::sleep(Duration::from_millis(300));
            println!("{:>5}ms  blocker: 끝", ms());
        });
        ticker.await.unwrap();
    });
    // timer는 50ms에 맞춰 만료됐지만, wake된 ticker를 poll할 worker가 blocker에 붙잡혀 있었다.
}

// ---------------------------------------------------------------------------

fn main() {
    ms();
    let only: Option<u32> = std::env::args().nth(1).and_then(|s| s.parse().ok());
    let run = |n: u32| only.is_none_or(|o| o == n);
    let all: [(u32, fn()); 9] = [
        (1, scenario1),
        (2, scenario2),
        (3, scenario3),
        (4, scenario4),
        (5, scenario5),
        (6, scenario6),
        (7, scenario7),
        (8, scenario8),
        (9, scenario9),
    ];
    for (n, f) in all {
        if run(n) {
            f();
        }
    }
}
