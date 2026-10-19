// poll 횟수·시간·스레드를 기록하는 Future wrapper.
// 내부 Future를 그대로 poll하고 결과를 그대로 돌려주므로 동작은 바꾸지 않고 관찰만 한다.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Instant,
};

pub struct Probe<F> {
    label: &'static str,
    inner: Pin<Box<F>>,
    first_poll: Option<Instant>,
    polls: usize,
}

impl<F: Future> Probe<F> {
    pub fn new(label: &'static str, future: F) -> Self {
        Self {
            label,
            inner: Box::pin(future),
            first_poll: None,
            polls: 0,
        }
    }
}

impl<F: Future> Future for Probe<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.get_mut();
        me.polls += 1;

        let entered = Instant::now();
        let first = *me.first_poll.get_or_insert(entered);

        // TODO:
        // 1. inner를 현재 cx로 정확히 한번 poll한다.
        let poll = me.inner.as_mut().poll(cx);
        // 2. 반환 직후 두 시간구간을 측정한다.
        let exited = Instant::now();
        let total_ms = exited.duration_since(first).as_millis();
        let poll_call_us = exited.duration_since(entered).as_micros();
        // 3. 아래 형식으로 한 줄 출력한다.
        // total_ms: 첫 poll 진입부터 현재까지
        // poll_call_us: 현재 poll 진입부터 현재까지
        //
        // label, polls, Pending/Ready, 두 시간, thread ID를 출력한다.
        println!(
            "label={} polls={} state={} total_ms={}ms poll_call_us={}us thread={:?}",
            me.label,
            me.polls,
            match poll {
                Poll::Ready(_) => "Ready",
                Poll::Pending => "Pending",
            },
            total_ms,
            poll_call_us,
            std::thread::current().id(),
        );
        // 4. 내부 Future가 반환한 Poll값을 그대로 반환한다.
        poll
    }
}
