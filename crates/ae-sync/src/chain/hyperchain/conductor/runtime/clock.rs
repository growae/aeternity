use super::{Clock, Error, Shared, lock};
use std::sync::{
    Arc, Mutex, TryLockError, Weak,
    atomic::{AtomicBool, Ordering},
};

// A read uses the actual current driver's clock, even while production is
// stopped. Retained clients cannot sample a retired/replaced generation.
#[derive(Clone)]
pub struct Client {
    shared: Weak<Shared>,
    pub(super) clock: Arc<Mutex<Box<dyn Clock>>>,
    stop: Arc<AtomicBool>,
    generation: u64,
}
impl Client {
    pub(super) fn new(
        shared: &Arc<Shared>,
        clock: impl Clock,
        stop: Arc<AtomicBool>,
        generation: u64,
    ) -> Self {
        Self {
            shared: Arc::downgrade(shared),
            clock: Arc::new(Mutex::new(Box::new(clock))),
            stop,
            generation,
        }
    }
    pub fn check(&self) -> Result<(), Error> {
        let shared = self.shared.upgrade().ok_or(Error::Closed)?;
        let c = lock(&shared.control);
        if self.stop.load(Ordering::Acquire)
            || c.stop
            || c.quiescing
            || c.joined
            || !c.ready
            || c.driver_exited
            || c.driver_failure.is_some()
            || c.status.failure.is_some()
            || c.status.session_replacing
            || c.status.session_generation != self.generation
            || c.driver_generation != self.generation
        {
            return Err(Error::Closed);
        }
        Ok(())
    }
    // Bounded blocking work only: at most one caller can enter the injected
    // clock. Contention fails without waiting or creating a detached task.
    pub fn now(&self) -> Result<u64, Error> {
        self.check()?;
        let clock = self.clock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => Error::Backpressured,
            TryLockError::Poisoned(_) => Error::DriverPanicked,
        })?;
        self.check()?;
        let (wall, _) = clock.now()?;
        drop(clock);
        self.check()?;
        Ok(wall)
    }
}
