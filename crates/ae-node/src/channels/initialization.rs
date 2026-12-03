use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, timeout_at};

// Initialization acknowledgement is separate from transport establishment and
// from the first event action. OTP gen_statem:init_result acknowledges before
// enter installs that action. A negative timer can therefore fail after ack.
pub(super) struct Signal {
    ready: watch::Sender<bool>,
    activation: Option<oneshot::Receiver<()>>,
    lease: std::sync::Mutex<Option<Box<dyn Send>>>,
}
#[derive(Clone)]
pub(super) struct Receipt(watch::Receiver<bool>);
#[derive(Debug)]
pub(super) enum Error {
    Timeout,
    Failed,
}
impl Signal {
    pub fn new() -> (Self, Receipt) {
        let (ready, receipt) = watch::channel(false);
        (
            Self {
                ready,
                activation: None,
                lease: std::sync::Mutex::new(None),
            },
            Receipt(receipt),
        )
    }
    // The caller transfers runtime ownership synchronously, then activates the
    // actor. Cancellation before activation still retires the held job lease.
    pub fn hold(&mut self, activation: oneshot::Receiver<()>, lease: Box<dyn Send>) {
        self.activation = Some(activation);
        *self.lease.get_mut().unwrap_or_else(|e| e.into_inner()) = Some(lease);
    }
    pub async fn activated(&mut self) -> Result<(), Error> {
        if let Some(activation) = self.activation.take() {
            activation.await.map_err(|_| Error::Failed)?;
        }
        Ok(())
    }
    pub fn acknowledge(&mut self) {
        self.lease
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        self.ready.send_replace(true);
    }
    pub fn acknowledged(&self) -> bool {
        *self.ready.borrow()
    }
}
impl Receipt {
    pub async fn wait(&mut self, deadline: Instant) -> Result<(), Error> {
        loop {
            if *self.0.borrow() {
                return Ok(());
            }
            timeout_at(deadline, self.0.changed())
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(|_| Error::Failed)?;
        }
    }
}
