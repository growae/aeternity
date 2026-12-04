use std::{
    ops::{Deref, DerefMut},
    sync::{LockResult, MutexGuard, PoisonError},
};
use tokio::sync::watch;

// Wake the owner after an unwinding operation has actually poisoned and
// released its mutex. Cleanup acquired during an existing unwind is harmless.
pub(crate) struct Guard<'a, T> {
    inner: Option<MutexGuard<'a, T>>,
    changes: &'a watch::Sender<()>,
    was_panicking: bool,
}
impl<'a, T> Guard<'a, T> {
    pub(crate) fn observe(
        lock: LockResult<MutexGuard<'a, T>>,
        changes: &'a watch::Sender<()>,
    ) -> LockResult<Self> {
        let wrap = |inner| Self {
            inner: Some(inner),
            changes,
            was_panicking: std::thread::panicking(),
        };
        match lock {
            Ok(inner) => Ok(wrap(inner)),
            Err(error) => Err(PoisonError::new(wrap(error.into_inner()))),
        }
    }
}
impl<T> Deref for Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.inner.as_ref().expect("live guard")
    }
}
impl<T> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.inner.as_mut().expect("live guard")
    }
}
impl<T> Drop for Guard<'_, T> {
    fn drop(&mut self) {
        let poisoned = !self.was_panicking && std::thread::panicking();
        drop(self.inner.take());
        if poisoned {
            self.changes.send_replace(());
        }
    }
}
