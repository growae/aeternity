use super::{Error, observe, publisher_owner::RestartBudget, ttl};
use ae_types::{AccountPublicKey, Hash256};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Disposition {
    #[default]
    Fresh,
    Resumed,
    ResetIdentity {
        discarded: usize,
    },
    ResetDisabled {
        discarded: usize,
    },
}

// The retained state contains no runtime handle, metric sink, snapshot, block
// body, timer or publication command. Existing bounds and query phases apply.
#[derive(Default)]
pub(super) struct State {
    pub queue: ttl::Queue,
    pub last_height: Option<u64>,
    pub revision: Option<u64>,
    pub seen: Vec<Hash256>,
    pub window: observe::Window,
}
pub(super) struct Checkpoint {
    pub key: AccountPublicKey,
    pub state: State,
    // Separate from key-specific observation state: enabled rekey/reload keeps
    // the same allowance; only a successful disabled/cold lifetime resets it.
    pub restarts: RestartBudget,
}
pub(super) type Completion = Result<Option<Checkpoint>, Error>;

enum Saved {
    Empty(Disposition),
    Observed(Box<Checkpoint>),
}
enum Slot {
    Available(Saved),
    Reserved,
    Unjoined,
    Uncertain,
}

// One parent belongs to one retained application Storage. Standalone runtime
// launches use their own fresh parent; there is no process-global registry.
#[derive(Clone)]
pub(crate) struct Parent(Arc<Mutex<Slot>>);
impl Default for Parent {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Slot::Available(Saved::Empty(
            Disposition::Fresh,
        )))))
    }
}
impl Parent {
    pub(crate) fn reserve(&self) -> Result<Reservation, Error> {
        let mut slot = self.0.lock().map_err(|_| Error::UncertainState)?;
        let previous = std::mem::replace(&mut *slot, Slot::Reserved);
        match previous {
            Slot::Available(Saved::Observed(checkpoint))
                if checkpoint.state.queue.len() != 0
                    && (checkpoint.state.revision.is_none()
                        || checkpoint.state.last_height.is_none()) =>
            {
                // Legacy or otherwise uninitialized queued state has no catch-up
                // anchor. New jobs require a baseline, but that cannot repair an
                // existing capsule. Park every hash rather than inventing history.
                *slot = Slot::Available(Saved::Observed(checkpoint));
                Err(Error::UninitializedState)
            }
            Slot::Available(saved) => Ok(Reservation {
                parent: Some(self.clone()),
                spawned: false,
                start: Start(Arc::new(Mutex::new(Some(saved)))),
            }),
            other => {
                let error = match &other {
                    Slot::Reserved => Error::Busy,
                    Slot::Unjoined => Error::UnjoinedState,
                    Slot::Uncertain => Error::UncertainState,
                    Slot::Available(_) => unreachable!(),
                };
                *slot = other;
                Err(error)
            }
        }
    }
}

// Only this pre-start cell is shared with the not-yet-bound thread. It is
// emptied once; the running engine owns State directly with no lock held.
pub(super) struct Start(Arc<Mutex<Option<Saved>>>);
impl Start {
    pub fn begin(self, key: AccountPublicKey) -> Result<(Checkpoint, Disposition), Error> {
        let saved = self
            .0
            .lock()
            .map_err(|_| Error::UncertainState)?
            .take()
            .ok_or(Error::UncertainState)?;
        let (state, restarts, disposition) = match saved {
            Saved::Observed(checkpoint) if checkpoint.key == key => {
                (checkpoint.state, checkpoint.restarts, Disposition::Resumed)
            }
            Saved::Observed(checkpoint) => (
                State::default(),
                checkpoint.restarts,
                Disposition::ResetIdentity {
                    discarded: checkpoint.state.queue.len(),
                },
            ),
            Saved::Empty(disposition) => (State::default(), RestartBudget::default(), disposition),
        };
        Ok((
            Checkpoint {
                key,
                state,
                restarts,
            },
            disposition,
        ))
    }
}

// Not Clone: exactly one owner can mark the state reusable, and only after
// joining the actual thread. Dropping a bound owner is not a successful join.
pub(crate) struct Reservation {
    parent: Option<Parent>,
    spawned: bool,
    start: Start,
}
impl Reservation {
    // The factory has std::thread::spawn's contract: Err means no thread was
    // started. Keep the original state accessible until spawning succeeds.
    pub(super) fn spawn<T>(
        mut self,
        spawn: impl FnOnce(Start) -> std::io::Result<JoinHandle<T>>,
    ) -> Result<(Self, JoinHandle<T>), Error> {
        let start = Start(self.start.0.clone());
        match spawn(start) {
            Ok(thread) => {
                self.spawned = true;
                Ok((self, thread))
            }
            Err(_) => {
                self.restore_unstarted();
                Err(Error::Unavailable)
            }
        }
    }
    fn put(&mut self, next: Slot) {
        if let Some(parent) = self.parent.take() {
            let mut slot = parent.0.lock().unwrap_or_else(|e| e.into_inner());
            // No second reservation can exist, even while the worker has
            // finished but its join has not yet been observed.
            *slot = next;
        }
    }
    fn take_unstarted(&self) -> Option<Saved> {
        self.start.0.lock().ok()?.take()
    }
    fn restore_unstarted(&mut self) {
        let next = self
            .take_unstarted()
            .map(Slot::Available)
            .unwrap_or(Slot::Uncertain);
        self.put(next);
    }
    pub(super) fn joined(mut self, result: Result<Option<Checkpoint>, Error>) {
        match result {
            Ok(Some(checkpoint)) => {
                self.put(Slot::Available(Saved::Observed(Box::new(checkpoint))))
            }
            Ok(None) => self.restore_unstarted(),
            Err(_) => self.put(Slot::Uncertain),
        }
    }
    // Called only once a monitor-disabled runtime has actually launched. A
    // failed preparation/launch must instead return the untouched reservation.
    pub(crate) fn disabled(mut self) {
        let saved = self.take_unstarted();
        let next = match saved {
            Some(Saved::Observed(checkpoint)) => {
                Slot::Available(Saved::Empty(Disposition::ResetDisabled {
                    discarded: checkpoint.state.queue.len(),
                }))
            }
            Some(Saved::Empty(disposition)) => Slot::Available(Saved::Empty(disposition)),
            None => Slot::Uncertain,
        };
        self.put(next);
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if self.spawned {
            self.put(Slot::Unjoined);
        } else {
            self.restore_unstarted();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(value: u8) -> AccountPublicKey {
        AccountPublicKey([value; 32])
    }
    fn saved(parent: &Parent, value: u8) {
        let lease = parent.reserve().unwrap();
        let (lease, worker) = lease
            .spawn(|start| {
                std::thread::Builder::new().spawn(move || {
                    let (mut checkpoint, _) = start.begin(key(value)).unwrap();
                    checkpoint.state.revision = Some(17);
                    checkpoint.state.last_height = Some(9);
                    checkpoint.state.seen.push(Hash256([3; 32]));
                    checkpoint
                        .state
                        .queue
                        .insert(9, Hash256([4; 32]), 11.into());
                    checkpoint
                })
            })
            .unwrap_or_else(|_| panic!("worker start"));
        lease.joined(Ok(Some(worker.join().unwrap())));
    }
    #[test]
    fn state_is_exclusive_until_actual_join_and_resumes_without_cloning() {
        let parent = Parent::default();
        saved(&parent, 1);
        let lease = parent.reserve().unwrap();
        assert!(matches!(parent.reserve(), Err(Error::Busy)));
        let (lease, worker) = lease
            .spawn(|start| {
                std::thread::Builder::new().spawn(move || {
                    let (checkpoint, disposition) = start.begin(key(1)).unwrap();
                    assert_eq!(disposition, Disposition::Resumed);
                    assert_eq!(checkpoint.state.revision, Some(17));
                    assert_eq!(checkpoint.state.last_height, Some(9));
                    assert_eq!(checkpoint.state.seen, vec![Hash256([3; 32])]);
                    assert_eq!(checkpoint.state.queue.len(), 1);
                    checkpoint
                })
            })
            .unwrap_or_else(|_| panic!("worker start"));
        let state = worker.join().unwrap();
        assert!(matches!(parent.reserve(), Err(Error::Busy)));
        lease.joined(Ok(Some(state)));
        drop(parent.reserve().unwrap());
    }
    #[test]
    fn spawn_failure_and_prestart_cancellation_restore_original_state() {
        let parent = Parent::default();
        saved(&parent, 1);
        drop(parent.reserve().unwrap());
        let failed = parent
            .reserve()
            .unwrap()
            .spawn::<()>(|_| Err(std::io::Error::other("ordinary thread creation failure")));
        assert!(matches!(failed, Err(Error::Unavailable)));
        let lease = parent.reserve().unwrap();
        let (lease, worker) = lease
            .spawn(|start| std::thread::Builder::new().spawn(move || start.begin(key(1))))
            .unwrap_or_else(|_| panic!("worker start"));
        let (checkpoint, disposition) = worker.join().unwrap().unwrap();
        assert_eq!(disposition, Disposition::Resumed);
        assert_eq!(checkpoint.state.queue.len(), 1);
        assert_eq!(checkpoint.state.revision, Some(17));
        lease.joined(Ok(Some(checkpoint)));
    }
    #[test]
    fn latest_candidate_checkpoint_wins_and_identity_reset_is_explicit() {
        let parent = Parent::default();
        saved(&parent, 1);
        let lease = parent.reserve().unwrap();
        let (lease, worker) = lease
            .spawn(|start| {
                std::thread::Builder::new().spawn(move || {
                    let (mut checkpoint, _) = start.begin(key(1)).unwrap();
                    assert!(checkpoint.state.queue.confirm(&Hash256([4; 32])));
                    checkpoint.state.revision = Some(18);
                    checkpoint
                })
            })
            .unwrap_or_else(|_| panic!("worker start"));
        lease.joined(Ok(Some(worker.join().unwrap())));
        let lease = parent.reserve().unwrap();
        let (lease, worker) = lease
            .spawn(|start| std::thread::Builder::new().spawn(move || start.begin(key(2))))
            .unwrap_or_else(|_| panic!("worker start"));
        let (checkpoint, disposition) = worker.join().unwrap().unwrap();
        assert_eq!(disposition, Disposition::ResetIdentity { discarded: 0 });
        assert_eq!(checkpoint.state.revision, None);
        assert_eq!(checkpoint.state.queue.len(), 0);
        lease.joined(Ok(Some(checkpoint)));
    }
    #[test]
    fn accepted_queue_without_initial_baseline_is_retained_but_not_reusable() {
        let parent = Parent::default();
        let mut state = State::default();
        state.queue.insert(0, Hash256([8; 32]), 2.into());
        parent.reserve().unwrap().joined(Ok(Some(Checkpoint {
            key: key(1),
            state,
            restarts: RestartBudget::default(),
        })));
        assert!(matches!(parent.reserve(), Err(Error::UninitializedState)));
        assert!(matches!(parent.reserve(), Err(Error::UninitializedState)));
        // Parking precedes identity/disabled selection. Neither warm path can
        // discard these accepted hashes by opting into a fresh observer.
        assert!(matches!(
            parent.reserve().map(Reservation::disabled),
            Err(Error::UninitializedState)
        ));
        let changed = parent.reserve().and_then(|reservation| {
            reservation
                .spawn(|start| std::thread::Builder::new().spawn(move || start.begin(key(2))))
        });
        assert!(matches!(changed, Err(Error::UninitializedState)));
        let slot = parent.0.lock().unwrap();
        let Slot::Available(Saved::Observed(checkpoint)) = &*slot else {
            panic!("retained state")
        };
        assert_eq!(checkpoint.state.queue.len(), 1);
        assert_eq!(checkpoint.state.revision, None);
    }
    #[test]
    fn disabled_launch_resets_and_unjoined_or_uncertain_state_cannot_be_reused() {
        let parent = Parent::default();
        saved(&parent, 1);
        parent.reserve().unwrap().disabled();
        let lease = parent.reserve().unwrap();
        let (lease, worker) = lease
            .spawn(|start| std::thread::Builder::new().spawn(move || start.begin(key(1))))
            .unwrap_or_else(|_| panic!("worker start"));
        let (checkpoint, disposition) = worker.join().unwrap().unwrap();
        assert_eq!(disposition, Disposition::ResetDisabled { discarded: 1 });
        assert_eq!(checkpoint.state.queue.len(), 0);
        lease.joined(Ok(Some(checkpoint)));
        let (lease, worker) = parent
            .reserve()
            .unwrap()
            .spawn(|start| std::thread::Builder::new().spawn(move || start.begin(key(1))))
            .unwrap_or_else(|_| panic!("worker start"));
        drop(lease);
        worker.join().unwrap().unwrap();
        assert!(matches!(parent.reserve(), Err(Error::UnjoinedState)));
        let other = Parent::default();
        other.reserve().unwrap().joined(Err(Error::WorkerPanicked));
        assert!(matches!(other.reserve(), Err(Error::UncertainState)));
    }

    // These tests use the production allowance with supplied monotonic samples.
    // They exercise real custody threads and joins, not child failures or sleeps.
    fn join_checkpoint_worker(
        parent: &Parent,
        value: u8,
    ) -> (Reservation, Checkpoint, Disposition) {
        let (lease, worker) = parent
            .reserve()
            .unwrap()
            .spawn(|start| std::thread::Builder::new().spawn(move || start.begin(key(value))))
            .unwrap_or_else(|_| panic!("worker start"));
        let (checkpoint, disposition) = worker.join().unwrap().unwrap();
        // Actual joining alone does not release the reservation. The caller
        // returns its latest complete checkpoint through joined() afterward.
        assert!(matches!(parent.reserve(), Err(Error::Busy)));
        (lease, checkpoint, disposition)
    }
    fn saved_with_allowance(parent: &Parent, start: std::time::Instant) {
        saved(parent, 1);
        let (lease, mut checkpoint, disposition) = join_checkpoint_worker(parent, 1);
        assert_eq!(disposition, Disposition::Resumed);
        for second in 0..5 {
            assert!(
                checkpoint
                    .restarts
                    .allow(start + std::time::Duration::from_secs(second))
            );
        }
        lease.joined(Ok(Some(checkpoint)));
    }
    #[test]
    fn healthy_join_and_enabled_rekey_preserve_restart_allowance() {
        use std::time::{Duration, Instant};
        // Equality and one-past use independent logical lifetimes.
        for (second, allowed) in [(10, false), (11, true)] {
            let parent = Parent::default();
            let start = Instant::now();
            saved_with_allowance(&parent, start);
            let (lease, checkpoint, disposition) = join_checkpoint_worker(&parent, 1);
            assert_eq!(disposition, Disposition::Resumed);
            assert_eq!(checkpoint.state.revision, Some(17));
            assert_eq!(checkpoint.state.last_height, Some(9));
            assert_eq!(checkpoint.state.seen, vec![Hash256([3; 32])]);
            assert_eq!(checkpoint.state.queue.len(), 1);
            lease.joined(Ok(Some(checkpoint)));

            let (lease, mut checkpoint, disposition) = join_checkpoint_worker(&parent, 2);
            assert_eq!(disposition, Disposition::ResetIdentity { discarded: 1 });
            assert_eq!(checkpoint.key, key(2));
            assert_eq!(checkpoint.state.revision, None);
            assert_eq!(checkpoint.state.last_height, None);
            assert!(checkpoint.state.seen.is_empty());
            assert_eq!(checkpoint.state.queue.len(), 0);
            assert_eq!(
                checkpoint
                    .restarts
                    .allow(start + Duration::from_secs(second)),
                allowed
            );
            lease.joined(Ok(Some(checkpoint)));
        }
    }
    #[test]
    fn cancelled_unbound_and_failed_spawn_keep_latest_restart_allowance() {
        use std::time::{Duration, Instant};
        for (second, allowed) in [(11, false), (12, true)] {
            let parent = Parent::default();
            let start = Instant::now();
            saved_with_allowance(&parent, start);
            drop(parent.reserve().unwrap());
            let failure = parent
                .reserve()
                .unwrap()
                .spawn::<()>(|_| Err(std::io::Error::other("ordinary thread creation failure")));
            assert!(matches!(failure, Err(Error::Unavailable)));
            let (lease, worker) = parent
                .reserve()
                .unwrap()
                .spawn(|_start| std::thread::Builder::new().spawn(|| ()))
                .unwrap_or_else(|_| panic!("unbound worker start"));
            worker.join().unwrap();
            lease.joined(Ok(None));

            let (lease, mut checkpoint, disposition) = join_checkpoint_worker(&parent, 1);
            assert_eq!(disposition, Disposition::Resumed);
            assert!(checkpoint.state.queue.confirm(&Hash256([4; 32])));
            checkpoint.state.revision = Some(18);
            assert!(checkpoint.restarts.allow(start + Duration::from_secs(11)));
            lease.joined(Ok(Some(checkpoint)));
            // Recovery takes the latest healthy candidate checkpoint, including
            // its fifth retained attempt at eleven, after the attempt at zero aged out.
            drop(parent.reserve().unwrap());
            let (lease, mut checkpoint, disposition) = join_checkpoint_worker(&parent, 1);
            assert_eq!(disposition, Disposition::Resumed);
            assert_eq!(checkpoint.state.revision, Some(18));
            assert_eq!(checkpoint.state.queue.len(), 0);
            assert_eq!(
                checkpoint
                    .restarts
                    .allow(start + Duration::from_secs(second)),
                allowed
            );
            lease.joined(Ok(Some(checkpoint)));
        }
    }
    #[test]
    fn successful_disabled_and_cold_lifetimes_reset_restart_allowance() {
        use std::time::{Duration, Instant};
        let parent = Parent::default();
        let start = Instant::now();
        saved_with_allowance(&parent, start);
        parent.reserve().unwrap().disabled();
        let (lease, mut checkpoint, disposition) = join_checkpoint_worker(&parent, 1);
        assert_eq!(disposition, Disposition::ResetDisabled { discarded: 1 });
        assert_eq!(checkpoint.state.queue.len(), 0);
        assert_eq!(checkpoint.state.revision, None);
        for _ in 0..5 {
            assert!(checkpoint.restarts.allow(start + Duration::from_secs(9)));
        }
        assert!(!checkpoint.restarts.allow(start + Duration::from_secs(9)));
        lease.joined(Ok(Some(checkpoint)));

        let cold = Parent::default();
        let (lease, mut checkpoint, disposition) = join_checkpoint_worker(&cold, 1);
        assert_eq!(disposition, Disposition::Fresh);
        assert_eq!(checkpoint.state.queue.len(), 0);
        for _ in 0..5 {
            assert!(checkpoint.restarts.allow(start + Duration::from_secs(9)));
        }
        assert!(!checkpoint.restarts.allow(start + Duration::from_secs(9)));
        lease.joined(Ok(Some(checkpoint)));
    }
}
