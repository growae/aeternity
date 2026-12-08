// Concrete EOE publication bridge: no queue, blocking pool or sampler is
// created here. Signed bytes already carry the shared frame reservation.
use super::{Binding, Error, Fault};
use crate::{blocking, tx_pool_push};
use ae_hyperchain::eoe::{
    coordinator::managed::{Capacity, Disposition, Publication},
    pool::Wake,
    runtime::publication::{Port, Receipt},
};
use ae_mempool::hc_votes::{self as policy, Event};
use std::sync::{Arc, Mutex};
use tokio::{
    runtime::Handle,
    sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch},
    task::JoinSet,
};

// A representation allowance inside the existing shared continuation budget,
// not an increased quota. The concrete spawned future is checked against it
// before any external effect; signed payload bytes are charged separately.
pub const RESPONSE_BYTES: usize = 4096;
pub struct Publisher {
    port: Arc<Bridge>,
}
struct Bridge {
    capacity: Capacity,
    regulator: tx_pool_push::Regulator,
    votes: Binding,
    runtime: Handle,
    stop: watch::Sender<bool>,
    slots: Arc<Semaphore>,
    tasks: Mutex<JoinSet<()>>,
}
impl Publisher {
    pub fn new(
        capacity: Capacity,
        regulator: tx_pool_push::Regulator,
        votes: Binding,
        runtime: Handle,
    ) -> Self {
        Self {
            port: Arc::new(Bridge {
                capacity,
                regulator,
                votes,
                runtime,
                stop: watch::channel(false).0,
                slots: Arc::new(Semaphore::new(2)),
                tasks: Mutex::new(JoinSet::new()),
            }),
        }
    }
    // Includes completed but unread response slots.
    pub fn outstanding(&self) -> usize {
        2 - self.port.slots.available_permits()
    }
    pub fn port(&self) -> Arc<dyn Port> {
        self.port.clone()
    }
    // First close/fence the EOE caller. Then drain this owner while the exact
    // vote authority is alive; accepted receipts ignore observer/stop signals.
    pub async fn finish(&self) {
        self.port.stop.send_replace(true);
        self.port.slots.close();
        let mut tasks =
            std::mem::take(&mut *self.port.tasks.lock().unwrap_or_else(|e| e.into_inner()));
        while tasks.join_next().await.is_some() {}
    }
}
impl Drop for Publisher {
    fn drop(&mut self) {
        self.port.stop.send_replace(true);
        self.port.slots.close();
    }
}
struct Response {
    value: Result<policy::PushOutcome, tx_pool_push::votes::Error>,
    _slot: OwnedSemaphorePermit,
    _retention: Publication,
}
struct Notify(Wake);
impl Drop for Notify {
    fn drop(&mut self) {
        self.0.notify();
    }
}
impl Port for Bridge {
    fn capacity(&self) -> Capacity {
        self.capacity.clone()
    }
    fn response_bytes(&self) -> usize {
        RESPONSE_BYTES
    }
    fn submit(
        &self,
        publication: Publication,
        wake: Wake,
    ) -> Result<Box<dyn Receipt>, Disposition> {
        if *self.stop.borrow() {
            return Err(Disposition::Retired);
        }
        // Fixed two-slot owner survives EOE replacement. An unread response
        // holds its slot/frame charge until consumed or dropped.
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Disposition::ResourceLimit)?;
        let (sender, response) = oneshot::channel();
        let (timeout_sender, timeout) = oneshot::channel();
        let (cancel, observer) = watch::channel(false);
        let operation = tx_pool_push::votes::Operation {
            regulator: self.regulator.clone(),
            stop: self.stop.subscribe(),
            observer,
            binding: self.votes.clone(),
            transaction: publication.signed.clone(),
            event: Event::Created,
            timed_out: timeout_sender,
            wake: Some(wake.clone()),
        };
        let notify = Notify(wake);
        let future = async move {
            let _notify = notify;
            let value = tx_pool_push::votes::operation(operation).await;
            let _ = sender.send(Response {
                value,
                _slot: slot,
                _retention: publication,
            });
        };
        let represented = std::mem::size_of_val(&future)
            .checked_add(std::mem::size_of::<Observed>())
            .and_then(|n| n.checked_add(std::mem::size_of::<Response>()))
            .and_then(|n| n.checked_add(512))
            .ok_or(Disposition::ResourceLimit)?;
        if represented > RESPONSE_BYTES {
            return Err(Disposition::ResourceLimit);
        }
        let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        // Serialize admission against finish taking this set. No task can be
        // inserted after the final drain owner has detached its handles.
        if *self.stop.borrow() {
            return Err(Disposition::Retired);
        }
        while tasks.try_join_next().is_some() {}
        tasks.spawn_on(future, &self.runtime);
        Ok(Box::new(Observed {
            response,
            timeout: Some(timeout),
            cancel,
        }))
    }
}
struct Observed {
    response: oneshot::Receiver<Response>,
    timeout: Option<oneshot::Receiver<()>>,
    cancel: watch::Sender<bool>,
}
impl Observed {
    fn result(&mut self) -> Option<Result<policy::PushOutcome, tx_pool_push::votes::Error>> {
        if let Some(timeout) = &mut self.timeout {
            match timeout.try_recv() {
                Ok(()) => return Some(Err(tx_pool_push::votes::Error::TimedOut)),
                Err(oneshot::error::TryRecvError::Closed) => self.timeout = None,
                Err(oneshot::error::TryRecvError::Empty) => (),
            }
        }
        match self.response.try_recv() {
            Ok(response) => Some(response.value),
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => Some(Err(
                tx_pool_push::votes::Error::Blocking(blocking::Error::Stopped),
            )),
        }
    }
}
impl Drop for Observed {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
    }
}
impl Receipt for Observed {
    fn try_result(&mut self) -> Option<Result<bool, Disposition>> {
        self.result().map(|result| match result {
            Ok(_) => Ok(true), // Both accepted duplicates and cache hits are ok.
            Err(tx_pool_push::votes::Error::Vote(Error::Pool(
                policy::Error::OnlyHcVoteAllowed | policy::Error::InvalidAtProtocol,
            ))) => Ok(false),
            Err(tx_pool_push::votes::Error::Vote(Error::Pool(policy::Error::Signature(error)))) => {
                match error {
                    ae_execution::transactions::SignatureError::ResourceLimit => {
                        Err(Disposition::ResourceLimit)
                    }
                    error if error.is_operational() => Err(Disposition::FailedKnown),
                    _ => Ok(false),
                }
            }
            Err(tx_pool_push::votes::Error::Vote(Error::Pool(policy::Error::ResourceLimit))) => {
                Err(Disposition::ResourceLimit)
            }
            Err(tx_pool_push::votes::Error::Vote(Error::Worker(Fault::Busy))) => {
                Err(Disposition::ResourceLimit)
            }
            Err(tx_pool_push::votes::Error::Vote(
                Error::UnknownReceipt(_) | Error::RetiredReceipt(_) | Error::Worker(Fault::Stopped),
            ))
            | Err(tx_pool_push::votes::Error::TimedOut) => Err(Disposition::Unknown),
            Err(tx_pool_push::votes::Error::Blocking(error)) => Err(blocking_disposition(error)),
            Err(tx_pool_push::votes::Error::Cancelled) => Err(Disposition::Retired),
            Err(tx_pool_push::votes::Error::Queue(_) | tx_pool_push::votes::Error::Vote(_)) => {
                Err(Disposition::FailedKnown)
            }
        })
    }
}
fn blocking_disposition(error: blocking::Error) -> Disposition {
    match error {
        blocking::Error::Busy | blocking::Error::Configuration => Disposition::ResourceLimit,
        blocking::Error::Cancelled => Disposition::Retired,
        blocking::Error::Stopped => Disposition::Unknown,
        blocking::Error::Panicked | blocking::Error::Spawn => Disposition::Unknown,
    }
}
