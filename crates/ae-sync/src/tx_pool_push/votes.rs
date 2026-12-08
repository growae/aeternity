// Both HC vote origins enter this wrapper after exactly one native cache miss.
// The original blocking reservation owns input and response bytes throughout;
// waiting for queue admission or an exact receipt occupies no blocking worker.
use super::{CALLBACK_TIMEOUT, Driver, blocking, cancelled, jobs};
use crate::votes;
use ae_hyperchain::eoe::pool::Wake;
use ae_mempool::{hc_votes as policy, pool::Signed};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{
    runtime::Handle,
    sync::{oneshot, watch},
    time::Instant,
};

#[derive(Debug)]
pub(crate) enum Error {
    Vote(votes::Error),
    Blocking(blocking::Error),
    Queue(super::Error),
    Cancelled,
    // Outward native call timeout. The accepted receipt is still drained by
    // the owner; this disposition cannot be relabelled as no mutation.
    TimedOut,
}
type Completion = Result<policy::PushOutcome, Error>;
type Deferred = blocking::Deferred<Completion>;
pub(crate) struct Ticket {
    pending: blocking::Pending<Completion>,
    timeout: Option<oneshot::Receiver<()>>,
    cancel: watch::Sender<bool>,
}
impl Future for Ticket {
    type Output = Completion;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(timeout) = &mut self.timeout {
            match Pin::new(timeout).poll(cx) {
                Poll::Ready(Ok(())) => return Poll::Ready(Err(Error::TimedOut)),
                Poll::Ready(Err(_)) => self.timeout = None,
                Poll::Pending => (),
            }
        }
        Pin::new(&mut self.pending)
            .poll(cx)
            .map(|r| r.map_err(Error::Blocking).and_then(|v| v))
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
    }
}
struct NotifyOnDrop(Option<Wake>);
impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        if let Some(wake) = &self.0 {
            wake.notify();
        }
    }
}
fn complete(task: Deferred, value: Completion, wake: &Option<Wake>) {
    task.complete(value);
    if let Some(wake) = wake {
        wake.notify();
    }
}
async fn current(binding: &mut votes::Binding) -> Result<votes::Client, votes::Error> {
    loop {
        if binding.is_closed() {
            return Err(votes::Fault::Stopped.into());
        }
        if let Some(client) = binding.current() {
            return Ok(client);
        }
        binding.changed().await;
    }
}
impl Driver {
    // The runtime is captured by the composing async owner. EOE's own std
    // thread may submit through this boundary without entering another runtime.
    pub(crate) fn submit_vote(
        &self,
        runtime: &Handle,
        reservation: blocking::Reservation,
        binding: votes::Binding,
        transaction: Arc<Signed>,
        event: policy::Event,
        wake: Option<Wake>,
    ) -> Result<Ticket, blocking::Error> {
        let owner = self.clone();
        let runtime = runtime.clone();
        let (cancel, observer) = watch::channel(false);
        let (timed_out, timeout) = oneshot::channel();
        let notify = NotifyOnDrop(wake.clone());
        let pending = reservation.deferred(move |task| {
            if task.cancellation().cancelled() || *owner.0.stop.borrow() {
                complete(task, Err(Error::Cancelled), &wake);
                return;
            }
            let next = owner.clone();
            owner.spawn(&runtime, async move {
                let _notify = notify;
                let result = operation(Operation {
                    regulator: next.0.regulator.clone(),
                    stop: next.0.stop.subscribe(),
                    observer,
                    binding,
                    transaction,
                    event,
                    timed_out,
                    wake: wake.clone(),
                })
                .await;
                complete(task, result, &wake);
            });
        })?;
        Ok(Ticket {
            pending,
            timeout: Some(timeout),
            cancel,
        })
    }
}
pub(crate) struct Operation {
    pub regulator: super::Regulator,
    pub stop: watch::Receiver<bool>,
    pub observer: watch::Receiver<bool>,
    pub binding: votes::Binding,
    pub transaction: Arc<Signed>,
    pub event: policy::Event,
    pub timed_out: oneshot::Sender<()>,
    pub wake: Option<Wake>,
}
// Shared by ingress Deferred jobs and the two-slot EOE bridge. Neither caller
// holds a database/cache/coordinator guard while this operation awaits owners.
pub(crate) async fn operation(input: Operation) -> Completion {
    let Operation {
        regulator,
        mut stop,
        mut observer,
        mut binding,
        transaction,
        event,
        timed_out,
        wake,
    } = input;
    let client = tokio::select! {
        biased;
        _ = cancelled(&mut stop) => return Err(Error::Cancelled),
        _ = cancelled(&mut observer) => return Err(Error::Cancelled),
        result = current(&mut binding) => result.map_err(Error::Vote)?,
    };
    // Once entered, observe this exact cache operation before any cancellation
    // decision; a replacement or cache restart never repeats a completed miss.
    let prepared = client
        .prepare_managed(transaction, event)
        .map_err(Error::Vote)?
        .wait()
        .await
        .map_err(Error::Vote)?;
    let miss = match prepared {
        policy::admission::Prepared::Cached => return Ok(policy::PushOutcome::Cached),
        policy::admission::Prepared::Miss(miss) => miss,
    };
    let lease = tokio::select! {
        biased;
        _ = cancelled(&mut stop) => return Err(Error::Cancelled),
        _ = cancelled(&mut observer) => return Err(Error::Cancelled),
        result = regulator.ask() => result.map_err(Error::Queue)?,
    };
    // Post-grant selected-state preflight fixes one endpoint. Its opaque token
    // and reserved response slot are submitted once, with no redirection.
    let client = binding
        .current()
        .ok_or(Error::Vote(votes::Fault::Stopped.into()))?;
    let call = client
        .validate_managed(miss)
        .map_err(Error::Vote)?
        .wait()
        .await
        .map_err(Error::Vote)?;
    let receipt = call.submit().map_err(Error::Vote)?;
    let submitted = Instant::now();
    wait_receipt(receipt, lease, submitted, timed_out, wake)
        .await
        .map_err(Error::Vote)
}
#[cfg(test)]
async fn drain(
    task: Deferred,
    receipt: impl Future<Output = Result<policy::PushOutcome, votes::Error>>,
    lease: jobs::Lease,
    submitted: Instant,
    timed_out: oneshot::Sender<()>,
    wake: Option<Wake>,
) {
    let result = wait_receipt(receipt, lease, submitted, timed_out, wake.clone()).await;
    complete(task, result.map_err(Error::Vote), &wake);
}
async fn wait_receipt(
    receipt: impl Future<Output = Result<policy::PushOutcome, votes::Error>>,
    lease: jobs::Lease,
    submitted: Instant,
    timed_out: oneshot::Sender<()>,
    wake: Option<Wake>,
) -> Result<policy::PushOutcome, votes::Error> {
    let mut receipt = std::pin::pin!(receipt);
    tokio::select! {
        biased;
        result = &mut receipt => { drop(lease); result },
        _ = tokio::time::sleep_until(submitted + CALLBACK_TIMEOUT) => {
            // Match the ordinary path's final receive0 after timer expiry.
            let ready = std::future::poll_fn(|cx| Poll::Ready(receipt.as_mut().poll(cx))).await;
            drop(lease);
            match ready {
                Poll::Ready(result) => result,
                Poll::Pending => {
                    let _ = timed_out.send(());
                    if let Some(wake) = &wake { wake.notify(); }
                    // Callback lease ended. Original byte/work credits and the
                    // exact accepted receipt remain owned until it settles.
                    receipt.await
                },
            }
        },
    }
}

#[cfg(test)]
mod tests;
