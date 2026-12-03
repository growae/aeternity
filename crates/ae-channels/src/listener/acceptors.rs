// aesc_acceptors replaces exited workers while the listening socket is alive.
// Keep each retry local to its accept slot; errors must not retire the binding.
use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};
use tokio::time::{Sleep, sleep};

const FIRST_RETRY: Duration = Duration::from_millis(10);
const MAX_RETRY: Duration = Duration::from_secs(1);

type Accepted = (TcpStream, SocketAddr);
type Accept = Pin<Box<dyn Future<Output = std::io::Result<Accepted>> + Send>>;
fn accept(listener: Arc<TcpListener>) -> Accept {
    Box::pin(async move { listener.accept().await })
}
pub(super) enum Failure {
    Io(std::io::ErrorKind),
    Panic,
}
struct Slot {
    future: Accept,
    delay: Duration,
    waiting: Option<Pin<Box<Sleep>>>,
}
impl Slot {
    fn new(listener: Arc<TcpListener>) -> Self {
        Self {
            future: accept(listener),
            delay: FIRST_RETRY,
            waiting: None,
        }
    }
    fn poll(
        &mut self,
        listener: &Arc<TcpListener>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Accepted, Failure>> {
        if let Some(waiting) = &mut self.waiting {
            if waiting.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.waiting = None;
        }
        // A panicking future is discarded, never resumed. Sockets and their
        // leases stay owned by the worker, including while retries are asleep.
        let result = match catch_unwind(AssertUnwindSafe(|| self.future.as_mut().poll(cx))) {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(result)) => result.map_err(|e| Failure::Io(e.kind())),
            Err(_) => Err(Failure::Panic),
        };
        self.future = accept(listener.clone());
        if result.is_err() {
            self.waiting = Some(Box::pin(sleep(self.delay)));
            self.delay = (self.delay * 2).min(MAX_RETRY);
        } else {
            self.delay = FIRST_RETRY;
        }
        Poll::Ready(result)
    }
}
pub(super) struct Acceptors {
    slots: Vec<Slot>,
    next: usize,
}
impl Acceptors {
    #[cfg(test)]
    pub(super) fn inject(
        &mut self,
        index: usize,
        future: impl Future<Output = std::io::Result<Accepted>> + Send + 'static,
    ) {
        self.slots[index].future = Box::pin(future);
    }
    pub(super) fn new(count: usize, listener: &Arc<TcpListener>) -> Self {
        Self {
            slots: (0..count).map(|_| Slot::new(listener.clone())).collect(),
            next: 0,
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }
    pub(super) fn poll(
        &mut self,
        listener: &Arc<TcpListener>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Accepted, Failure>> {
        for offset in 0..self.slots.len() {
            let index = (self.next + offset) % self.slots.len();
            if let Poll::Ready(result) = self.slots[index].poll(listener, cx) {
                self.next = (index + 1) % self.slots.len();
                return Poll::Ready(result);
            }
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests;
