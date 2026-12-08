// Nonblocking EOE publication seam. Implementations own accepted callbacks
// independently of the observer, including their exact old completion receipt.
use super::*;
use coordinator::managed::{self, Disposition};

pub trait Receipt: Send {
    // No wait and no retry. Unknown is a terminal outward disposition; the
    // implementation must still retain/drain its accepted mutation receipt.
    fn try_result(&mut self) -> Option<Result<bool, Disposition>>;
}
pub trait Port: Send + Sync {
    fn capacity(&self) -> managed::Capacity;
    fn response_bytes(&self) -> usize {
        0
    }
    fn ready(&self) -> bool {
        true
    }
    fn attach_wake(&self, _wake: pool::Wake) {}
    // Reserve the response slot before accepting any externally visible work.
    // Dropping the returned observer may cancel only unaccepted queue waiting.
    fn submit(
        &self,
        publication: managed::Publication,
        wake: pool::Wake,
    ) -> Result<Box<dyn Receipt>, Disposition>;
}
pub(super) struct Driver<A, C> {
    port: Arc<dyn Port>,
    owner: managed::Owner<A, C>,
    receipts: [Option<Box<dyn Receipt>>; 2],
    wake: pool::Wake,
}
impl<A: NodeReader + Clone, C: NodeReader + Clone> Driver<A, C> {
    pub(super) fn new(
        service: &mut Coordinator<A, C>,
        port: Arc<dyn Port>,
        wake: pool::Wake,
    ) -> Result<Self, coordinator::Error> {
        let owner = managed::Owner::new(service, port.capacity(), port.response_bytes())?;
        port.attach_wake(wake.clone());
        Ok(Self {
            port,
            owner,
            receipts: [None, None],
            wake,
        })
    }
    pub(super) fn runnable(&self, service: &Coordinator<A, C>) -> bool {
        self.owner.runnable(service)
    }
    pub(super) fn poll(
        &mut self,
        service: &mut Coordinator<A, C>,
        order: &impl MapOrder,
        clock: impl Fn() -> u64,
    ) -> Result<(), coordinator::Error> {
        for (i, mode) in [Mode::Fork, Mode::Length].into_iter().enumerate() {
            if let Some(result) = self.receipts[i].as_mut().and_then(|r| r.try_result()) {
                self.receipts[i] = None;
                let id = self.owner.waiting(mode).expect("owned receipt");
                match result {
                    Ok(accepted) => self.owner.complete(service, &id, accepted, order)?,
                    Err(disposition) => {
                        self.owner.retire(service, mode, disposition);
                        return Err(coordinator::Error::Stopped);
                    }
                }
            }
            self.owner.finish(service, mode, clock())?;
            if self.receipts[i].is_none()
                && self.port.ready()
                && let Some(publication) = self
                    .owner
                    .take_publication(mode)
                    .map_err(|_| coordinator::Error::Stopped)?
            {
                match self.port.submit(publication, self.wake.clone()) {
                    Ok(receipt) => self.receipts[i] = Some(receipt),
                    Err(disposition) => {
                        self.owner.retire(service, mode, disposition);
                        return Err(coordinator::Error::Stopped);
                    }
                }
            }
        }
        Ok(())
    }
    pub(super) fn step(
        &mut self,
        service: &mut Coordinator<A, C>,
        order: &impl MapOrder,
        clock: impl Fn() -> u64,
    ) -> Result<bool, coordinator::Error> {
        let changed = self.owner.begin(service, order)?;
        self.poll(service, order, clock)?;
        Ok(changed)
    }
    pub(super) fn retire(&mut self, service: &mut Coordinator<A, C>) -> Vec<managed::Report> {
        self.owner.retire_all(service);
        self.receipts = [None, None];
        std::iter::from_fn(|| self.owner.pop_report()).collect()
    }
}

// A configured managed application starts with this port, not the immediate
// adapter. Before binding, each child retains its bounded frame and batch; no
// signed publication leaves the frame and no cache/queue effect can occur.
pub struct DeferredPort {
    capacity: managed::Capacity,
    response_bytes: usize,
    inner: std::sync::OnceLock<Arc<dyn Port>>,
    wake: std::sync::Mutex<Option<pool::Wake>>,
    closed: AtomicBool,
}
impl DeferredPort {
    pub fn new(
        config: coordinator::Config,
        response_bytes: usize,
    ) -> Result<Arc<Self>, coordinator::Error> {
        Ok(Arc::new(Self {
            capacity: managed::Capacity::new(config)?,
            response_bytes,
            inner: std::sync::OnceLock::new(),
            wake: std::sync::Mutex::new(None),
            closed: AtomicBool::new(false),
        }))
    }
    pub fn capacity(&self) -> managed::Capacity {
        self.capacity.clone()
    }
    pub fn bind(&self, port: Arc<dyn Port>) -> Result<(), coordinator::Error> {
        if self.closed.load(Ordering::Acquire)
            || !self.capacity.same_owner(&port.capacity())
            || port.response_bytes() > self.response_bytes
        {
            return Err(coordinator::Error::Stopped);
        }
        self.inner
            .set(port)
            .map_err(|_| coordinator::Error::Stopped)?;
        self.notify();
        Ok(())
    }
    fn notify(&self) {
        if let Some(wake) = &*self.wake.lock().unwrap_or_else(|e| e.into_inner()) {
            wake.notify();
        }
    }
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify();
    }
}
impl Port for DeferredPort {
    fn capacity(&self) -> managed::Capacity {
        self.capacity.clone()
    }
    fn response_bytes(&self) -> usize {
        self.response_bytes
    }
    fn ready(&self) -> bool {
        self.closed.load(Ordering::Acquire) || self.inner.get().is_some()
    }
    fn attach_wake(&self, wake: pool::Wake) {
        // The normal factory joins the old incarnation before replacement.
        *self.wake.lock().unwrap_or_else(|e| e.into_inner()) = Some(wake);
    }
    fn submit(
        &self,
        publication: managed::Publication,
        wake: pool::Wake,
    ) -> Result<Box<dyn Receipt>, Disposition> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Disposition::Retired);
        }
        self.inner
            .get()
            .ok_or(Disposition::Retired)?
            .submit(publication, wake)
    }
}
