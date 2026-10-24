// poll의 반환값이 "누구에게" 돌아가는지 눈으로 확인하는 예제.
// 문서: docs/async-tokio.md
//
// 실행 (repo root에서):
//   cargo run --manifest-path backend/Cargo.toml --example poll_chain            # 전체
//   cargo run --manifest-path backend/Cargo.toml --example poll_chain -- 3       # 시나리오 3만
//   (backend/에서는) cargo run --example poll_chain -- 7
//
// 시나리오
//   1. 미니 executor: runtime이 poll 반환값으로 하는 일 (tokio 없이)
//   2. 3단 중첩: task → outer async fn → mid async fn → leaf Future
//   3. 순차 .await 두 번: 한 상태머신이 await 지점을 기억하고 재개
//   4. join!: 한 번의 poll 안에서 자식 둘을 poll
//   5. spawn: 경계가 끊긴다 (별도 task, JoinHandle은 또 다른 Future)
//   6. 실수: waker를 등록하지 않고 Pending → 영원히 안 깨어남
//   7. 6을 고친 버전: waker를 복제해 저장하고, 완료한 쪽이 wake()

use std::{
    cell::Cell,
    future::Future,
    pin::Pin,
    sync::{Arc, Condvar, Mutex},
    task::{Context, Poll, Wake, Waker},
    thread,
    time::Duration,
};

// ---------------------------------------------------------------------------
// Trace: probe.rs의 Probe와 같은 "관찰만 하는" wrapper. 들여쓰기로 호출 깊이를 보여준다.
// ---------------------------------------------------------------------------

thread_local! {
    // poll은 동기 함수 호출이므로, 한 스레드 안에서 중첩 깊이를 세면 호출 스택이 보인다.
    static DEPTH: Cell<usize> = const { Cell::new(0) };
}

fn indent() -> String {
    "    ".repeat(DEPTH.with(|d| d.get()))
}

struct Trace<F> {
    label: &'static str,
    inner: Pin<Box<F>>,
    polls: usize,
}

impl<F: Future> Trace<F> {
    fn new(label: &'static str, f: F) -> Self {
        Self {
            label,
            inner: Box::pin(f),
            polls: 0,
        }
    }
}

impl<F: Future> Future for Trace<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let me = self.get_mut();
        me.polls += 1;
        println!("Trace: |{}→ poll {} (#{})", indent(), me.label, me.polls);

        DEPTH.with(|d| d.set(d.get() + 1));
        let poll = me.inner.as_mut().poll(cx); // 받은 cx를 그대로 내려보낸다
        DEPTH.with(|d| d.set(d.get() - 1));

        let state = if poll.is_ready() { "Ready" } else { "Pending" };
        println!("Trace: |{}← {} returns {} to its caller", indent(), me.label, state);
        poll // 내 caller(나를 .await한 상태머신 또는 executor)에게 그대로 돌려준다
    }
}

// ---------------------------------------------------------------------------
// Delay: leaf Future. 실제 소켓/타이머처럼 "외부"가 나중에 waker.wake()를 호출한다.
// (tokio에선 reactor/timer driver가 하는 일을 여기선 std 스레드가 흉내낸다)
// ---------------------------------------------------------------------------

struct Shared {
    done: bool,
    waker: Option<Waker>,
}

struct Delay {
    name: &'static str,
    dur: Duration,
    shared: Option<Arc<Mutex<Shared>>>,
}

fn delay(name: &'static str, ms: u64) -> Delay {
    Delay {
        name,
        dur: Duration::from_millis(ms),
        shared: None,
    }
}

impl Future for Delay {
    type Output = &'static str;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<&'static str> {
        let name = self.name;
        let dur = self.dur;
        let shared = self.shared.get_or_insert_with(|| {
            // 첫 poll: "I/O 시작". 완료되면 저장된 waker를 깨우는 외부 스레드를 띄운다.
            let s = Arc::new(Mutex::new(Shared {
                done: false,
                waker: None,
            }));
            let s2 = s.clone();
            thread::spawn(move || {
                //-- long-time job을 simulate
                thread::sleep(dur);
                let mut g = s2.lock().unwrap();
                g.done = true;
                if let Some(w) = g.waker.take() {
                    println!("Delay: [2]   [외부 스레드] {name} 완료 -> waker.wake()");
                    w.wake();
                }
            });
            s
        });

        let mut g = shared.lock().unwrap();
        if g.done {
            println!("Delay: [3] {}[LEAF {name}] 완료됨 -> Ready", indent());
            Poll::Ready(name)
        } else {
            // 핵심: Pending을 반환하기 전에 반드시 waker를 등록해 둔다.
            println!("Delay: [1] {}[LEAF {name}] 아직 -> waker 등록 후 Pending", indent());
            g.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

// ---------------------------------------------------------------------------
// 시나리오 1: 미니 executor. tokio의 scheduler가 하는 일을 30줄로.
// ---------------------------------------------------------------------------

struct ThreadWaker {
    woken: Mutex<bool>,
    cv: Condvar,
}

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        *self.woken.lock().unwrap() = true;
        println!("          ** [ThreadWaker]::wake() --> cv.notify_one()");
        self.cv.notify_one();
    }
}

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = Box::pin(fut);
    let tw = Arc::new(ThreadWaker {
        woken: Mutex::new(false),
        cv: Condvar::new(),
    });
    let waker = Waker::from(tw.clone());
    let mut cx = Context::from_waker(&waker);

    loop {
        println!("[Executor] ---- 최상위 future를 poll ----");
        match fut.as_mut().poll(&mut cx) {
            // 반환값의 최종 소비자는 여기다.
            Poll::Ready(v) => {
                println!("[executor] Ready 받음 -> 결과 반환, 끝");
                return v;
            }
            Poll::Pending => {
                println!("[Executor] Pending 받음 → wake()될 때까지 잠듦");
                let mut woken = tw.woken.lock().unwrap();
                while !*woken {
                    println!("[Executor] tw.cv.wait() <-- cond_var waiting for notify");
                    woken = tw.cv.wait(woken).unwrap();
                }
                *woken = false;
                println!("[Executor] 깨어남 -> 다시 poll");
            }
        }
    }
}

fn scenario1() {
    println!("\n===== 1. 미니 executor (tokio 없음) =====");
    let out = block_on(Trace::new("TASK", async {
        let a = Trace::new("LEAF", delay("A", 100)).await;
        format!("got {a}")
    }));
    println!("결과: {out}");
}

// ---------------------------------------------------------------------------
// 시나리오 2: 3단 중첩
// ---------------------------------------------------------------------------

async fn mid() -> &'static str {
    Trace::new("LEAF", delay("A", 100)).await
}

async fn outer() -> String {
    let v = Trace::new("MID", mid()).await;
    format!("outer got {v}")
}

async fn scenario2() {
    println!("\n===== 2. 3단 중첩: task → outer → mid → leaf =====");
    let out = Trace::new("OUTER", outer()).await;
    println!("결과: {out}");
}

// ---------------------------------------------------------------------------
// 시나리오 3: 순차 .await 두 번
// ---------------------------------------------------------------------------

async fn two_steps() -> String {
    let a = Trace::new("A", delay("A", 50)).await; // await 지점 #1
    let b = Trace::new("B", delay("B", 50)).await; // await 지점 #2
    format!("{a}+{b}")
}

async fn scenario3() {
    println!("\n===== 3. 순차 .await: 상태머신이 멈춘 지점을 기억 =====");
    let out = Trace::new("two_steps", two_steps()).await;
    println!("결과: {out}");
}

// ---------------------------------------------------------------------------
// 시나리오 4: join! — 한 번의 poll에서 자식 둘을 모두 poll
// ---------------------------------------------------------------------------

async fn scenario4() {
    println!("\n===== 4. join!: 동시 대기 =====");
    let out = Trace::new("join", async {
        tokio::join!(
            Trace::new("A(100ms)", delay("A", 100)),
            Trace::new("B(50ms)", delay("B", 50)),
        )
    })
    .await;
    println!("결과: {out:?}");
}

// ---------------------------------------------------------------------------
// 시나리오 5: spawn — 체인이 끊기고 별도 task가 된다
// ---------------------------------------------------------------------------

async fn scenario5() {
    println!("\n===== 5. spawn: 별도 task =====");
    let out = Trace::new("PARENT", async {
        let handle = tokio::spawn(Trace::new("CHILD-TASK", delay("C", 50)));
        // handle(JoinHandle)도 Future다. parent는 child를 직접 poll하지 않고
        // JoinHandle만 poll한다. child는 runtime이 따로 poll한다.
        Trace::new("JoinHandle", handle).await.unwrap()
    })
    .await;
    println!("결과: {out}");
}

// ---------------------------------------------------------------------------
// 시나리오 6: 흔한 실수 — waker 등록 없이 Pending
// ---------------------------------------------------------------------------

// 작업 자체는 50ms 뒤 끝나지만(done=true), 완료를 알릴 waker를 저장하지 않은 leaf.
struct Forgetful {
    done: Option<Arc<Mutex<bool>>>,
}

impl Future for Forgetful {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let done = self.done.get_or_insert_with(|| {
            let d = Arc::new(Mutex::new(false));
            let d2 = d.clone();
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                *d2.lock().unwrap() = true;
                println!("    [외부 스레드] 50ms: 작업 완료. 하지만 깨울 waker가 없다!");
            });
            d
        });
        if *done.lock().unwrap() {
            Poll::Ready(())
        } else {
            // 버그: cx.waker()를 아무 데도 저장하지 않고 Pending.
            let _ = cx.waker();
            Poll::Pending
        }
    }
}

async fn scenario6() {
    println!("\n===== 6. 실수: waker 없이 Pending =====");
    let start = std::time::Instant::now();
    let r = tokio::time::timeout(
        Duration::from_millis(1300),
        Trace::new("forgetful", Forgetful { done: None }),
    )
    .await;
    // 300ms에 timeout의 타이머가 (자기 waker로) task를 깨워서야 다시 poll된다.
    // 그때 forgetful이 우연히 Ready를 돌려줄 뿐. timeout이 없었다면 영원히 hang.
    println!(
        "결과: {r:?}, 경과 {}ms (실제 완료는 50ms였음)",
        start.elapsed().as_millis()
    );
}

// ---------------------------------------------------------------------------
// 시나리오 7: 6을 고친 버전 — waker를 저장하고, 완료한 쪽이 wake()
// ---------------------------------------------------------------------------

// done과 waker를 같은 Mutex에 둔다. 따로 두면
// "poll이 done=false 확인 → 외부가 done=true, waker 없음 → poll이 waker 저장 후 Pending"
// 순서에서 깨우는 사람이 없어진다 (lost wakeup).
struct WakeState {
    done: bool,
    waker: Option<Waker>,
}

struct Remembering {
    state: Option<Arc<Mutex<WakeState>>>,
}

impl Future for Remembering {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let state = self.state.get_or_insert_with(|| {
            let s = Arc::new(Mutex::new(WakeState {
                done: false,
                waker: None,
            }));
            let s2 = s.clone();
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                let mut st = s2.lock().unwrap();
                st.done = true;
                if let Some(w) = st.waker.take() {
                    println!("Remembering: [2] ****   [외부 스레드] 50ms: 작업 완료 → 저장된 waker.wake()");
                    w.wake();  // <-- [*2] ③ task를 실행 대기열에 다시 넣는다
                }
            });
            s
        });
        let mut st = state.lock().unwrap();
        if st.done {
            println!("Remembering: [3] 완료됨 -> Ready");
            Poll::Ready(())
        } else {
            // cx.waker()는 이번 poll 동안만 유효한 참조. clone해서 소유한 Waker를 남긴다.
            // poll될 때마다 덮어써서 항상 최신 waker를 들고 있게 한다.
            println!("Remembering: [1] 아직 -> waker 등록 후 Pending");
            st.waker = Some(cx.waker().clone()); // <-- [*1] ① 복제해서 ② 외부와 공유하는 곳에 저장
            Poll::Pending
        }
    }
}

async fn scenario7() {
    println!("\n===== 7. 고친 버전: waker 저장 후 Pending =====");
    let start = std::time::Instant::now();
    let r = tokio::time::timeout(
        Duration::from_millis(300),
        Trace::new("REMEMBERING", Remembering { state: None }),
    )
    .await;
    // 50ms에 외부 스레드가 wake()하므로 timeout(300ms)을 기다리지 않고 바로 다시 poll된다.
    println!(
        "결과: {r:?}, 경과 {}ms (실제 완료는 50ms였음)",
        start.elapsed().as_millis()
    );
}

// ---------------------------------------------------------------------------

fn main() {
    let only: Option<u32> = std::env::args().nth(1).and_then(|s| s.parse().ok());
    let run = |n: u32| only.is_none_or(|o| o == n);

    if run(1) {
        scenario1();
    }

    // 출력 순서를 결정적으로 만들려고 current_thread runtime을 쓴다.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        if run(2) {
            scenario2().await;
        }
        if run(3) {
            scenario3().await;
        }
        if run(4) {
            scenario4().await;
        }
        if run(5) {
            scenario5().await;
        }
        if run(6) {
            scenario6().await;
        }
        if run(7) {
            scenario7().await;
        }
    });
}
