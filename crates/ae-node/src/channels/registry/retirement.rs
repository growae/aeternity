use super::*;
use ae_channels::opening::Closing;
use std::{future::Future, pin::Pin, time::Duration};
use tokio::{sync::watch, task::JoinHandle, time::Instant};

pub(in crate::channels) type Sending =
    Pin<Box<dyn Future<Output = Result<(), ae_channels::noise::session::Error>> + Send>>;
type Wait = Pin<Box<dyn Future<Output = ()> + Send>>;

struct Task(JoinHandle<()>);
impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}
#[derive(Default)]
struct State {
    sealed: bool,
    tasks: Vec<Task>,
}
#[derive(Default)]
pub(in crate::channels) struct Registry(Mutex<State>);
impl Registry {
    pub(in crate::channels) fn count(&self) -> usize {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.tasks.retain(|task| !task.0.is_finished());
        state.tasks.len()
    }
    pub(in crate::channels) fn begin(
        &self,
        mut closing: Closing,
        sending: Option<Sending>,
    ) -> Wait {
        // Dropping a pending ticket cancels the admitted write. Keep it
        // through the driver join even when logical shutdown finishes early.
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.tasks.retain(|task| !task.0.is_finished());
        let runtime = tokio::runtime::Handle::try_current();
        if state.sealed || state.tasks.len() >= OWNERS || runtime.is_err() {
            // No unbounded waiting queue and no early admission release when
            // the node cannot take final ownership. The existing caller owns
            // this full join, including across its borrowed timeout waits.
            return Box::pin(async move {
                closing.join().await;
                drop(sending);
            });
        }
        let (publish, mut logical) = watch::channel(false);
        let task = runtime.expect("checked runtime").spawn(async move {
            let end = Instant::now() + Duration::from_secs(180);
            if closing.wait_logical_until(end).await.is_some() {
                // Opening::Closing has released application guards, but still
                // owns the complete Noise driver, output, credits and socket.
                publish.send_replace(true);
            }
            closing.join().await;
            drop(sending);
            publish.send_replace(true);
        });
        state.tasks.push(Task(task));
        Box::pin(async move {
            while !*logical.borrow_and_update() {
                if logical.changed().await.is_err() {
                    break;
                }
            }
        })
    }
    pub(super) async fn finish(&self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).sealed = true;
        while self.count() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}
impl runtime::Handle {
    /// Transfer final channel cleanup synchronously to the bounded node owner.
    /// The returned wait observes logical closure. Dropping it cannot cancel an
    /// accepted transfer; node shutdown still waits for the complete join.
    /// If transfer is unavailable, the returned future retains the full join
    /// and admission instead, and must remain owned by the caller.
    pub fn retire_channel_transport(&self, closing: Closing) -> Wait {
        self.information.channel_registry.1.begin(closing, None)
    }
}
