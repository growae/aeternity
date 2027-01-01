use std::{
    collections::{BTreeSet, VecDeque},
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    thread::{self, JoinHandle},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Busy,
    Stopped,
    Cancelled,
    Panicked,
    Spawn,
}
#[derive(Clone)]
pub struct Cancellation(Arc<AtomicBool>);
impl Cancellation {
    pub fn cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}
type Job = Box<dyn FnOnce() + Send>;
struct Queue {
    stopped: bool,
    jobs: VecDeque<Job>,
}
struct Shared {
    queue: Mutex<Queue>,
    wake: Condvar,
}
struct Inner {
    shared: Arc<Shared>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    byte_limit: usize,
    bulk: Option<Bulk>,
    work: Arc<Work>,
}
// Tokio's fair acquire_many can tie up the remaining bytes while waiting
// for an earlier large read to finish. Queue excess reads of the fixed
// weight first, before they claim any part of the shared budget.
struct Bulk {
    weight: usize,
    slots: Arc<Semaphore>,
}
struct Work {
    state: Mutex<WorkState>,
    released: OnceLock<tokio::sync::Notify>,
    changed: tokio::sync::watch::Sender<()>,
}
#[derive(Default)]
struct WorkState {
    issued: u64,
    pending: BTreeSet<u64>,
}
struct WorkGuard {
    work: Arc<Work>,
    id: u64,
}
impl Drop for WorkGuard {
    fn drop(&mut self) {
        self.work
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending
            .remove(&self.id);
        self.work.changed.send_replace(());
    }
}
impl Inner {
    fn stop(&self) {
        let mut queue = self.shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        queue.stopped = true;
        queue.jobs.clear();
        self.slots.close();
        self.bytes.close();
        if let Some(bulk) = &self.bulk {
            bulk.slots.close();
        }
        self.shared.wake.notify_all();
    }
    fn join(&self) {
        let threads = std::mem::take(&mut *self.threads.lock().unwrap_or_else(|e| e.into_inner()));
        for thread in threads {
            let _ = thread.join();
        }
    }
}
impl Drop for Inner {
    fn drop(&mut self) {
        // Cancellation cannot orphan a running database/cache operation. Normal
        // shutdown waits asynchronously before joining; abrupt owner drop may
        // block here until its already-running bounded operations return.
        self.stop();
        self.join();
    }
}
struct Response<T> {
    result: Result<T, Error>,
    credits: Credits,
}
pub struct Credits {
    _slot: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
    _bulk: Option<OwnedSemaphorePermit>,
    // Fields drop in declaration order. Notify observers only after the job
    // and all its bytes have actually returned to the pool.
    tracked: Option<Tracked>,
    _release: Release,
}
struct Release(Arc<Work>);
impl Drop for Release {
    fn drop(&mut self) {
        if let Some(signal) = self.0.released.get() {
            signal.notify_waiters();
        }
    }
}
struct Tracked(tokio::sync::watch::Sender<usize>);
impl Drop for Tracked {
    fn drop(&mut self) {
        self.0.send_modify(|active| *active -= 1);
    }
}
pub struct Retained<T> {
    pub value: T,
    pub credits: Credits,
}
pub struct Pending<T> {
    receiver: oneshot::Receiver<Response<T>>,
    cancel: Cancellation,
}
impl<T> Pending<T> {
    pub async fn retained(mut self) -> Result<Retained<T>, Error> {
        let response = (&mut self.receiver).await.map_err(|_| Error::Stopped)?;
        Ok(Retained {
            value: response.result?,
            credits: response.credits,
        })
    }
    pub fn try_result(&mut self) -> Option<Result<T, Error>> {
        match self.receiver.try_recv() {
            Ok(response) => Some(response.result),
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => Some(Err(Error::Stopped)),
        }
    }
    pub fn cancel(&self) {
        self.cancel.0.store(true, Ordering::Release);
    }
}
impl<T> Future for Pending<T> {
    type Output = Result<T, Error>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(&mut self.receiver).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(response)) => Poll::Ready(response.result),
            Poll::Ready(Err(_)) => Poll::Ready(Err(Error::Stopped)),
        }
    }
}
impl<T> Drop for Pending<T> {
    fn drop(&mut self) {
        self.cancel.0.store(true, Ordering::Release);
    }
}
#[derive(Clone)]
pub struct Pool(Arc<Inner>);
pub struct Reservation {
    pool: Pool,
    credits: Credits,
}
// A logical job may yield between bounded blocking steps without releasing its
// original input/output quota or occupying a worker while another owner acts.
#[derive(Clone)]
pub(crate) struct Executor(std::sync::Weak<Inner>);
pub(crate) struct Deferred<T> {
    sender: Option<oneshot::Sender<Response<T>>>,
    credits: Option<Credits>,
    cancel: Cancellation,
    _work: WorkGuard,
}
impl<T: Send + 'static> Deferred<T> {
    pub fn cancellation(&self) -> Cancellation {
        self.cancel.clone()
    }
    pub fn complete(mut self, value: T) {
        self.respond(Ok(value));
    }
    fn respond(&mut self, result: Result<T, Error>) {
        if let Some(sender) = self.sender.take() {
            let credits = self.credits.take().expect("deferred credits");
            let _ = sender.send(Response { result, credits });
        }
    }
    pub fn schedule(self, executor: &Executor, operation: impl FnOnce(Self) + Send + 'static) {
        let Some(pool) = executor.0.upgrade() else {
            return;
        };
        let mut queue = pool.shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        if queue.stopped {
            return;
        }
        // The logical job owns capacity throughout. Steps do not reserve it
        // again, and a later step cannot multiply the number of live jobs.
        let work = Pool::work(&pool.work);
        let Ok(work) = work else {
            return;
        };
        queue.jobs.push_back(Box::new(move || {
            let _work = work;
            // Deferred::drop resolves panic/closed receipts even if the
            // operation unwinds before it can publish a domain result.
            let _ = catch_unwind(AssertUnwindSafe(|| operation(self)));
        }));
        pool.shared.wake.notify_one();
    }
}
impl<T> Drop for Deferred<T> {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            let credits = self.credits.take().expect("deferred credits");
            let _ = sender.send(Response {
                result: Err(if std::thread::panicking() {
                    Error::Panicked
                } else {
                    Error::Stopped
                }),
                credits,
            });
        }
    }
}
impl Reservation {
    // Track the full lifetime, including a queued job, deferred submission,
    // cancellation and retained response. No input or snapshot is cloned.
    pub(crate) fn tracked(mut self, count: &tokio::sync::watch::Sender<usize>) -> Self {
        count.send_modify(|active| *active += 1);
        self.credits.tracked = Some(Tracked(count.clone()));
        self
    }
    pub(crate) fn deferred<T: Send + 'static>(
        self,
        operation: impl FnOnce(Deferred<T>) + Send + 'static,
    ) -> Result<Pending<T>, Error> {
        if self.pool.stopped() {
            return Err(Error::Stopped);
        }
        let work = Pool::work(&self.pool.0.work)?;
        let (sender, receiver) = oneshot::channel();
        let cancel = Cancellation(Arc::new(AtomicBool::new(false)));
        let task = Deferred {
            sender: Some(sender),
            credits: Some(self.credits),
            cancel: cancel.clone(),
            _work: work,
        };
        task.schedule(&self.pool.executor(), operation);
        Ok(Pending { receiver, cancel })
    }
    pub fn submit<T: Send + 'static>(
        self,
        operation: impl FnOnce(Cancellation) -> T + Send + 'static,
    ) -> Result<Pending<T>, Error> {
        self.pool.enqueue(self.credits, operation)
    }
}
impl Pool {
    pub(crate) fn executor(&self) -> Executor {
        Executor(Arc::downgrade(&self.0))
    }
    fn work(work: &Arc<Work>) -> Result<WorkGuard, Error> {
        let mut state = work.state.lock().unwrap_or_else(|e| e.into_inner());
        let id = state.issued.checked_add(1).ok_or(Error::Busy)?;
        state.issued = id;
        state.pending.insert(id);
        Ok(WorkGuard {
            work: work.clone(),
            id,
        })
    }
    pub fn new(threads: usize, jobs: usize, bytes: usize) -> Result<Self, Error> {
        Self::named("ae-sync-read", threads, jobs, bytes)
    }
    pub fn named(
        name: &'static str,
        threads: usize,
        jobs: usize,
        bytes: usize,
    ) -> Result<Self, Error> {
        Self::named_with_bulk(name, threads, jobs, bytes, None)
    }
    pub(crate) fn named_with_bulk(
        name: &'static str,
        threads: usize,
        jobs: usize,
        bytes: usize,
        bulk_weight: Option<usize>,
    ) -> Result<Self, Error> {
        let maximum = Semaphore::MAX_PERMITS.min(u32::MAX as usize);
        if !(1..=32).contains(&threads)
            || jobs == 0
            || jobs > maximum
            || bytes == 0
            || bytes > maximum
            || bulk_weight.is_some_and(|weight| weight == 0 || weight > bytes)
        {
            return Err(Error::Configuration);
        }
        let pool = Self(Arc::new(Inner {
            shared: Arc::new(Shared {
                queue: Mutex::new(Queue {
                    stopped: false,
                    jobs: VecDeque::new(),
                }),
                wake: Condvar::new(),
            }),
            threads: Mutex::new(vec![]),
            slots: Arc::new(Semaphore::new(jobs)),
            bytes: Arc::new(Semaphore::new(bytes)),
            byte_limit: bytes,
            bulk: bulk_weight.map(|weight| Bulk {
                weight,
                slots: Arc::new(Semaphore::new(jobs.min(bytes / weight))),
            }),
            work: Arc::new(Work {
                state: Mutex::new(WorkState::default()),
                released: OnceLock::new(),
                changed: tokio::sync::watch::channel(()).0,
            }),
        }));
        for index in 0..threads {
            let shared = pool.0.shared.clone();
            let thread = thread::Builder::new()
                .name(format!("{name}-{index}"))
                .spawn(move || {
                    loop {
                        let job = {
                            let queue = shared.queue.lock().unwrap_or_else(|e| e.into_inner());
                            let mut queue = shared
                                .wake
                                .wait_while(queue, |q| !q.stopped && q.jobs.is_empty())
                                .unwrap_or_else(|e| e.into_inner());
                            if queue.stopped {
                                break;
                            }
                            queue.jobs.pop_front().expect("nonempty queue")
                        };
                        job();
                    }
                })
                .map_err(|_| Error::Spawn)?;
            pool.0
                .threads
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(thread);
        }
        Ok(pool)
    }
    // Create this future before attempting admission. notify_waiters also
    // reaches futures created before the release but not yet polled.
    pub(crate) fn released(&self) -> impl Future<Output = ()> + '_ {
        self.0
            .work
            .released
            .get_or_init(tokio::sync::Notify::new)
            .notified()
    }
    pub fn available(&self) -> (usize, usize) {
        (
            self.0.slots.available_permits(),
            self.0.bytes.available_permits(),
        )
    }
    pub fn stopped(&self) -> bool {
        self.0
            .shared
            .queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stopped
    }
    pub fn submit<T: Send + 'static>(
        &self,
        bytes: usize,
        operation: impl FnOnce(Cancellation) -> T + Send + 'static,
    ) -> Result<Pending<T>, Error> {
        self.reserve(bytes)?.submit(operation)
    }
    fn bulk_slots(&self, bytes: usize) -> Option<Arc<Semaphore>> {
        self.0
            .bulk
            .as_ref()
            .filter(|bulk| bulk.weight == bytes.max(1))
            .map(|bulk| bulk.slots.clone())
    }
    // A caller can charge work before acquiring input from an external peer.
    // Moving this reservation into the job does not release/reacquire capacity.
    pub fn reserve(&self, bytes: usize) -> Result<Reservation, Error> {
        if self.stopped() {
            return Err(Error::Stopped);
        }
        let bulk = self
            .bulk_slots(bytes)
            .map(|slots| slots.try_acquire_owned().map_err(|_| Error::Busy))
            .transpose()?;
        let slot = self
            .0
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let weight = u32::try_from(bytes.max(1)).map_err(|_| Error::Busy)?;
        let bytes = self
            .0
            .bytes
            .clone()
            .try_acquire_many_owned(weight)
            .map_err(|_| Error::Busy)?;
        Ok(Reservation {
            pool: self.clone(),
            credits: Credits {
                _slot: slot,
                _bytes: bytes,
                _bulk: bulk,
                tracked: None,
                _release: Release(self.0.work.clone()),
            },
        })
    }
    pub async fn submit_wait<T: Send + 'static>(
        &self,
        bytes: usize,
        operation: impl FnOnce(Cancellation) -> T + Send + 'static,
    ) -> Result<Pending<T>, Error> {
        self.reserve_wait(bytes).await?.submit(operation)
    }
    pub async fn reserve_wait(&self, bytes: usize) -> Result<Reservation, Error> {
        let weight = u32::try_from(bytes.max(1)).map_err(|_| Error::Busy)?;
        if bytes.max(1) > self.0.byte_limit {
            return Err(Error::Busy);
        }
        // Cancellation while waiting for bytes also gives back the slot.
        // Locals drop in reverse order, after which a waiter may retry.
        let release = Release(self.0.work.clone());
        let bulk = match self.bulk_slots(bytes) {
            Some(slots) => Some(slots.acquire_owned().await.map_err(|_| Error::Stopped)?),
            None => None,
        };
        let slot = self
            .0
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Stopped)?;
        let bytes = self
            .0
            .bytes
            .clone()
            .acquire_many_owned(weight)
            .await
            .map_err(|_| Error::Stopped)?;
        Ok(Reservation {
            pool: self.clone(),
            credits: Credits {
                _slot: slot,
                _bytes: bytes,
                _bulk: bulk,
                tracked: None,
                _release: release,
            },
        })
    }
    fn enqueue<T: Send + 'static>(
        &self,
        credits: Credits,
        operation: impl FnOnce(Cancellation) -> T + Send + 'static,
    ) -> Result<Pending<T>, Error> {
        let mut queue = self
            .0
            .shared
            .queue
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if queue.stopped {
            return Err(Error::Stopped);
        }
        let work = Self::work(&self.0.work)?;
        let (sender, receiver) = oneshot::channel();
        let cancel = Cancellation(Arc::new(AtomicBool::new(false)));
        let token = cancel.clone();
        let job = Box::new(move || {
            let _work = work;
            let result = if token.cancelled() {
                Err(Error::Cancelled)
            } else {
                catch_unwind(AssertUnwindSafe(|| operation(token))).map_err(|_| Error::Panicked)
            };
            let _ = sender.send(Response { result, credits });
        });
        queue.jobs.push_back(job);
        self.0.shared.wake.notify_one();
        Ok(Pending { receiver, cancel })
    }
    pub fn stop(&self) {
        self.0.stop();
    }
    // Wait for the accepted prefix, including cancelled queued work. Later
    // submissions and unread response credits do not extend this boundary.
    // Unlike join, this leaves the independent worker accepting new jobs.
    pub async fn drain(&self) {
        let mut changed = self.0.work.changed.subscribe();
        let target = self
            .0
            .work
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .issued;
        loop {
            if self
                .0
                .work
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pending
                .first()
                .is_none_or(|id| *id > target)
            {
                return;
            }
            let _ = changed.changed().await;
        }
    }
    pub(crate) fn join_blocking(&self) {
        self.0.join();
    }
    pub async fn join(&self) {
        loop {
            if self
                .0
                .threads
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .all(JoinHandle::is_finished)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        self.0.join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn capacity_returns_on_partial_wait_cancellation_and_retained_reply_drop() {
        let pool = Pool::new(1, 2, 8).unwrap();
        let held = pool.submit(6, |_| ()).unwrap().retained().await.unwrap();
        let mut waiting = Box::pin(pool.reserve_wait(4));
        std::future::poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        // The queued multi-permit request also holds the two remaining bytes.
        assert_eq!(pool.available(), (0, 0));
        let cancelled = pool.released();
        drop(waiting);
        // The first poll can be later than the actual release.
        tokio::time::timeout(std::time::Duration::from_secs(1), cancelled)
            .await
            .unwrap();
        assert_eq!(pool.available(), (1, 2));
        let mut returned = Box::pin(pool.released());
        assert!(matches!(pool.reserve(4), Err(Error::Busy)));
        std::future::poll_fn(|cx| {
            // A failed nonblocking attempt must not wake its own retry.
            assert!(returned.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(1), returned)
            .await
            .unwrap();
        assert_eq!(pool.available(), (2, 8));
        pool.stop();
        pool.join().await;
    }

    #[tokio::test]
    async fn queued_large_reads_leave_the_unused_budget_for_small_reads() {
        let pool = Pool::named_with_bulk("read", 1, 8, 128, Some(80)).unwrap();
        let first = pool.submit(80, |_| ()).unwrap().retained().await.unwrap();
        let mut next = Box::pin(pool.reserve_wait(80));
        std::future::poll_fn(|cx| {
            assert!(next.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(pool.available(), (7, 48));
        assert!(matches!(pool.reserve(49), Err(Error::Busy)));
        assert_eq!(pool.submit(48, |_| 42).unwrap().await, Ok(42));
        drop(first);
        let second = next.await.unwrap();
        assert_eq!(pool.available(), (7, 48));
        drop(second);
        assert_eq!(pool.available(), (8, 128));
        pool.stop();
        pool.join().await;
    }

    #[tokio::test]
    async fn bulk_waiters_cancel_and_stop_without_claiming_shared_credits() {
        let pool = Pool::named_with_bulk("read", 1, 4, 180, Some(80)).unwrap();
        let first = pool.reserve(80).unwrap();
        let second = pool.reserve_wait(80).await.unwrap();
        let mut cancelled = Box::pin(pool.reserve_wait(80));
        let mut waiting = Box::pin(pool.reserve_wait(80));
        std::future::poll_fn(|cx| {
            assert!(cancelled.as_mut().poll(cx).is_pending());
            assert!(waiting.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(cancelled);
        assert_eq!(pool.available(), (2, 20));
        drop(first);
        assert!(matches!(pool.reserve(80), Err(Error::Busy)));
        let third = waiting.await.unwrap();
        let mut stopped = Box::pin(pool.reserve_wait(80));
        std::future::poll_fn(|cx| {
            assert!(stopped.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        pool.stop();
        assert!(matches!(stopped.await, Err(Error::Stopped)));
        drop((second, third));
        pool.join().await;
    }

    #[tokio::test]
    async fn tracked_capacity_survives_deferred_completion_until_reply_release() {
        let pool = Pool::new(1, 3, 100).unwrap();
        let count = tokio::sync::watch::channel(0).0;
        let one = pool.reserve(70).unwrap().tracked(&count);
        let two = pool.reserve(25).unwrap().tracked(&count);
        assert_eq!(*count.borrow(), 2);
        drop(two);
        let ready = one
            .deferred(|job| job.complete(17))
            .unwrap()
            .retained()
            .await
            .unwrap();
        assert_eq!(*count.borrow(), 1);
        assert_eq!(pool.available(), (2, 30));
        let mut release = count.subscribe();
        drop(ready);
        release.changed().await.unwrap();
        assert_eq!(*release.borrow(), 0);
        assert_eq!(pool.available(), (3, 100));
        pool.stop();
        pool.join().await;
    }
    #[tokio::test]
    async fn deferred_work_yields_its_thread_but_keeps_original_capacity_and_drain_boundary() {
        let pool = Pool::new(1, 2, 8).unwrap();
        let writes = Pool::new(1, 1, 4).unwrap();
        let (parked, task) = oneshot::channel();
        let pending = pool
            .reserve(4)
            .unwrap()
            .deferred(move |task| {
                let _ = parked.send(task);
            })
            .unwrap();
        let task = task.await.unwrap();
        assert_eq!(pool.available(), (1, 4));
        assert_eq!(pool.submit(4, |_| 7).unwrap().await, Ok(7));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), pool.drain())
                .await
                .is_err()
        );
        pending.cancel();
        task.schedule(&writes.executor(), |task| {
            let cancelled = task.cancellation().cancelled();
            task.complete(cancelled);
        });
        pool.drain().await;
        assert_eq!(
            pool.available(),
            (1, 4),
            "unread response released its quota"
        );
        assert_eq!(pending.await, Ok(true));
        assert_eq!(pool.available(), (2, 8));
        pool.stop();
        writes.stop();
        pool.join().await;
        writes.join().await;
    }

    #[tokio::test]
    async fn deferred_panic_or_closed_destination_resolves_the_original_receipt() {
        let pool = Pool::new(1, 1, 4).unwrap();
        let pending = pool
            .reserve(4)
            .unwrap()
            .deferred::<()>(|_task| panic!("controlled deferred failure"))
            .unwrap();
        assert_eq!(pending.await, Err(Error::Panicked));
        assert_eq!(pool.submit(4, |_| 9).unwrap().await, Ok(9));
        let writes = Pool::new(1, 1, 4).unwrap();
        writes.stop();
        let executor = writes.executor();
        let pending = pool
            .reserve(4)
            .unwrap()
            .deferred(move |task| {
                task.schedule(&executor, |task| task.complete(1));
            })
            .unwrap();
        assert_eq!(pending.await, Err(Error::Stopped));
        pool.drain().await;
        assert_eq!(pool.available(), (1, 4));
        pool.stop();
        pool.join().await;
        writes.join().await;
    }
    #[tokio::test]
    async fn polling_and_explicit_cancellation_keep_unread_job_credits() {
        let pool = Pool::new(1, 2, 8).unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, observed) = oneshot::channel();
        let mut first = pool
            .submit(4, move |_| {
                started.send(()).unwrap();
                wait.recv().unwrap();
                7
            })
            .unwrap();
        observed.await.unwrap();
        let executed = Arc::new(AtomicBool::new(false));
        let flag = executed.clone();
        let mut second = pool
            .submit(4, move |_| flag.store(true, Ordering::Release))
            .unwrap();
        second.cancel();
        for _ in 0..3 {
            assert_eq!(first.try_result(), None);
            assert_eq!(second.try_result(), None);
            assert_eq!(pool.available(), (0, 0));
        }
        release.send(()).unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(result) = first.try_result() {
                    break result;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(result, Ok(7));
        assert_eq!(second.await, Err(Error::Cancelled));
        assert!(!executed.load(Ordering::Acquire));
        assert_eq!(pool.available(), (2, 8));
        pool.stop();
        pool.join().await;
    }
    #[tokio::test]
    async fn reservations_charge_capacity_before_work_and_transfer_through_unread_results() {
        let pool = Pool::new(1, 2, 8).unwrap();
        let first = pool.reserve(4).unwrap();
        assert_eq!(pool.available(), (1, 4));
        assert!(matches!(pool.reserve(5), Err(Error::Busy)));
        assert_eq!(pool.available(), (1, 4)); // Failed byte reservation returns its slot.
        let second = pool.reserve(4).unwrap();
        assert!(matches!(pool.submit(1, |_| 0), Err(Error::Busy)));
        let (done, observed) = oneshot::channel();
        let pending = first
            .submit(move |_| {
                done.send(()).unwrap();
                7
            })
            .unwrap();
        observed.await.unwrap();
        assert_eq!(pool.available(), (0, 0));
        assert_eq!(pending.await, Ok(7));
        assert_eq!(pool.available(), (1, 4));
        drop(second);
        assert_eq!(pool.available(), (2, 8));
        pool.stop();
        pool.join().await;
    }
    #[tokio::test]
    async fn stopping_a_pool_rejects_already_reserved_work_without_losing_capacity() {
        let pool = Pool::new(1, 1, 4).unwrap();
        let reservation = pool.reserve(4).unwrap();
        pool.stop();
        assert!(matches!(
            reservation.submit(|_| panic!("stopped work")),
            Err(Error::Stopped)
        ));
        assert_eq!(pool.available(), (1, 4));
        assert!(matches!(pool.reserve(4), Err(Error::Stopped)));
        pool.join().await;
    }
    #[tokio::test]
    async fn quotas_cover_unobserved_results_and_cancelled_queued_jobs_do_not_execute() {
        let pool = Pool::new(1, 1, 4).unwrap();
        let (started, observed) = oneshot::channel();
        let result = pool
            .submit(4, move |_| {
                let _ = started.send(());
                7
            })
            .unwrap();
        observed.await.unwrap();
        assert!(matches!(pool.submit(1, |_| 0), Err(Error::Busy)));
        assert_eq!(result.await, Ok(7));
        assert_eq!(pool.submit(4, |_| 8).unwrap().await, Ok(8));
        pool.stop();
        pool.join().await;
        let pool = Pool::new(1, 2, 8).unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, observed) = oneshot::channel();
        let running = pool
            .submit(4, move |_| {
                let _ = started.send(());
                wait.recv().unwrap();
                1
            })
            .unwrap();
        observed.await.unwrap();
        let executed = Arc::new(AtomicBool::new(false));
        let flag = executed.clone();
        let queued = pool
            .submit(4, move |_| flag.store(true, Ordering::Release))
            .unwrap();
        drop(queued);
        release.send(()).unwrap();
        assert_eq!(running.await, Ok(1));
        pool.stop();
        pool.join().await;
        assert!(!executed.load(Ordering::Acquire));
    }
    #[tokio::test]
    async fn abrupt_owner_drop_joins_running_jobs_and_contains_worker_panics() {
        let pool = Pool::new(1, 2, 8).unwrap();
        assert_eq!(
            pool.submit(1, |_| -> u8 { panic!("injected job failure") })
                .unwrap()
                .await,
            Err(Error::Panicked)
        );
        let (release, wait) = std::sync::mpsc::channel();
        let (started, observed) = oneshot::channel();
        let completed = Arc::new(AtomicBool::new(false));
        let flag = completed.clone();
        let running = pool
            .submit(1, move |_| {
                let _ = started.send(());
                wait.recv().unwrap();
                flag.store(true, Ordering::Release);
                9
            })
            .unwrap();
        observed.await.unwrap();
        let releaser = thread::spawn(move || {
            thread::sleep(std::time::Duration::from_millis(10));
            release.send(()).unwrap();
        });
        drop(pool);
        assert!(completed.load(Ordering::Acquire));
        assert_eq!(running.await, Ok(9));
        releaser.join().unwrap();
    }
    #[tokio::test]
    async fn asynchronous_capacity_wait_is_cancellable_and_oversize_never_waits() {
        let pool = Pool::new(1, 1, 4).unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, observed) = oneshot::channel();
        let running = pool
            .submit(4, move |_| {
                let _ = started.send(());
                wait.recv().unwrap();
                7
            })
            .unwrap();
        observed.await.unwrap();
        let executed = Arc::new(AtomicBool::new(false));
        let flag = executed.clone();
        let mut waiting =
            Box::pin(pool.submit_wait(4, move |_| flag.store(true, Ordering::Release)));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(1), waiting.as_mut())
                .await
                .is_err()
        );
        drop(waiting);
        release.send(()).unwrap();
        assert_eq!(running.await, Ok(7));
        assert_eq!(pool.submit_wait(4, |_| 8).await.unwrap().await, Ok(8));
        assert!(!executed.load(Ordering::Acquire));
        assert!(matches!(pool.submit_wait(5, |_| 0).await, Err(Error::Busy)));
        pool.stop();
        assert!(matches!(
            pool.submit_wait(1, |_| 0).await,
            Err(Error::Stopped)
        ));
        pool.join().await;
    }

    #[tokio::test]
    async fn drain_waits_for_accepted_prefix_without_waiting_for_later_work_or_reply_credits() {
        let pool = Pool::new(1, 4, 8).unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, observed) = oneshot::channel();
        let first = pool
            .submit(2, move |_| {
                started.send(()).unwrap();
                wait.recv().unwrap();
                1
            })
            .unwrap();
        observed.await.unwrap();
        let second = pool
            .submit(2, |_| -> () { panic!("cancelled queued work ran") })
            .unwrap();
        second.cancel();
        let mut draining = Box::pin(pool.drain());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut draining)
                .await
                .is_err()
        );
        let (later_release, later_wait) = std::sync::mpsc::channel();
        let (later_started, later_observed) = oneshot::channel();
        let later = pool
            .submit(2, move |_| {
                later_started.send(()).unwrap();
                later_wait.recv().unwrap();
                3
            })
            .unwrap();
        release.send(()).unwrap();
        later_observed.await.unwrap();
        let drained = tokio::time::timeout(std::time::Duration::from_secs(5), &mut draining).await;
        later_release.send(()).unwrap();
        assert!(drained.is_ok());
        assert!(!pool.stopped());
        assert_eq!(first.await, Ok(1));
        assert_eq!(second.await, Err(Error::Cancelled));
        assert_eq!(later.await, Ok(3));
        pool.stop();
        pool.join().await;
    }
    #[tokio::test]
    async fn drain_observes_older_running_work_after_out_of_order_completion_and_stop() {
        let pool = Pool::new(2, 3, 6).unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, observed) = oneshot::channel();
        let first = pool
            .submit(2, move |_| {
                started.send(()).unwrap();
                wait.recv().unwrap();
                1
            })
            .unwrap();
        observed.await.unwrap();
        assert_eq!(pool.submit(2, |_| 2).unwrap().await, Ok(2));
        let mut draining = Box::pin(pool.drain());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut draining)
                .await
                .is_err()
        );
        pool.stop();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut draining)
                .await
                .is_err()
        );
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), draining)
            .await
            .unwrap();
        assert_eq!(first.await, Ok(1));
        pool.join().await;
    }
}
