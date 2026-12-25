// Publication-only activation. No cache, runtime, key or receipt is owned here.
use super::CacheError as Error;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicU8, Ordering},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum State {
    #[default]
    Pending,
    Ready,
    Active,
    Discarded,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Candidate,
    Recovery,
    ServiceInputs,
    Immediate,
}
struct Entry {
    state: AtomicU8,
    role: Role,
}
#[derive(Clone)]
pub(crate) struct Permit {
    entry: Arc<Entry>,
    epoch: Option<Weak<Mutex<Epoch>>>,
}
struct Epoch {
    terminal: bool,
    recovering: bool,
    current: Weak<Entry>,
}
#[derive(Clone)]
pub(crate) struct Issuer(Arc<Mutex<Epoch>>);
impl Default for Issuer {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Epoch {
            terminal: false,
            recovering: false,
            current: Weak::new(),
        })))
    }
}
impl Permit {
    fn local(state: State, role: Role) -> Self {
        Self {
            entry: Arc::new(Entry {
                state: AtomicU8::new(state as u8),
                role,
            }),
            epoch: None,
        }
    }
    pub(crate) fn immediate() -> Self {
        Self::local(State::Active, Role::Immediate)
    }
    pub(crate) fn service_inputs() -> Self {
        Self::local(State::Pending, Role::ServiceInputs)
    }
    pub(crate) fn state(&self) -> State {
        match self.entry.state.load(Ordering::Acquire) {
            0 => State::Pending,
            1 => State::Ready,
            2 => State::Active,
            3 => State::Discarded,
            _ => unreachable!("publication permit state"),
        }
    }
    pub(crate) fn close(&self) {
        self.entry
            .state
            .store(State::Discarded as u8, Ordering::Release);
    }
    pub(crate) fn activate_service_inputs(&self) -> Result<(), Error> {
        if self.entry.role != Role::ServiceInputs || self.epoch.is_some() {
            return Err(Error::Conflict);
        }
        match self.entry.state.compare_exchange(
            State::Pending as u8,
            State::Active as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(()),
            Err(v) if v == State::Active as u8 => Ok(()),
            _ => Err(Error::Closed),
        }
    }
    // Called before an already-bound replacement starts any owner. A binding
    // retains its original role; recovery cannot relabel a stale candidate.
    pub(crate) fn check_binding(&self) -> Result<(), Error> {
        let epoch = self
            .epoch
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or(Error::Closed)?;
        let epoch = epoch.lock().map_err(|_| Error::Closed)?;
        check(&epoch, &self.entry)?;
        if self.state() != State::Pending {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}
fn check(epoch: &Epoch, entry: &Arc<Entry>) -> Result<(), Error> {
    if epoch.terminal {
        return Err(Error::Closed);
    }
    let role = if epoch.recovering {
        Role::Recovery
    } else {
        Role::Candidate
    };
    if entry.role != role
        || epoch
            .current
            .upgrade()
            .is_none_or(|current| !Arc::ptr_eq(&current, entry))
    {
        return Err(Error::Conflict);
    }
    Ok(())
}
// The transition identity survives a new binding within one replacement,
// but cannot keep a finished transition alive or issue publication permits.
pub(crate) struct EpochId(Weak<Mutex<Epoch>>);
impl EpochId {
    pub(crate) fn matches(&self, issuer: &Issuer) -> bool {
        self.0.ptr_eq(&Arc::downgrade(&issuer.0))
    }
}
impl Issuer {
    pub(crate) fn identity(&self) -> EpochId {
        EpochId(Arc::downgrade(&self.0))
    }

    pub(crate) fn bind(&self) -> Result<Permit, Error> {
        let mut epoch = self.0.lock().map_err(|_| Error::Closed)?;
        if epoch.terminal {
            return Err(Error::Closed);
        }
        if let Some(old) = epoch.current.upgrade() {
            old.state.store(State::Discarded as u8, Ordering::Release);
        }
        let permit = Permit {
            entry: Arc::new(Entry {
                state: AtomicU8::new(State::Pending as u8),
                role: if epoch.recovering {
                    Role::Recovery
                } else {
                    Role::Candidate
                },
            }),
            epoch: Some(Arc::downgrade(&self.0)),
        };
        epoch.current = Arc::downgrade(&permit.entry);
        Ok(permit)
    }
    pub(crate) fn pending(&self, permit: &Permit, recovery: bool) -> Result<(), Error> {
        if permit
            .epoch
            .as_ref()
            .and_then(Weak::upgrade)
            .is_none_or(|epoch| !Arc::ptr_eq(&epoch, &self.0))
        {
            return Err(Error::Conflict);
        }
        let epoch = self.0.lock().map_err(|_| Error::Closed)?;
        check(&epoch, &permit.entry)?;
        if epoch.recovering != recovery || permit.state() != State::Pending {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub(crate) fn ready(&self, permit: &Permit) -> Result<(), Error> {
        if permit
            .epoch
            .as_ref()
            .and_then(Weak::upgrade)
            .is_none_or(|epoch| !Arc::ptr_eq(&epoch, &self.0))
        {
            return Err(Error::Conflict);
        }
        let epoch = self.0.lock().map_err(|_| Error::Closed)?;
        check(&epoch, &permit.entry)?;
        match permit.entry.state.compare_exchange(
            State::Pending as u8,
            State::Ready as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(()),
            Err(v) if v == State::Ready as u8 => Ok(()),
            _ => Err(Error::Closed),
        }
    }
    pub(crate) fn recovery(&self) -> Result<(), Error> {
        let mut epoch = self.0.lock().map_err(|_| Error::Closed)?;
        if epoch.terminal {
            return Err(Error::Closed);
        }
        if !epoch.recovering {
            if let Some(old) = epoch.current.upgrade() {
                old.state.store(State::Discarded as u8, Ordering::Release);
            }
            epoch.current = Weak::new();
            epoch.recovering = true;
        }
        Ok(())
    }
    // Cache commit calls this while holding the cache lock, after final inputs
    // are installed. Only Ready opens; direct commit of unready input discards.
    pub(crate) fn commit(&self) -> Result<(), Error> {
        let mut epoch = self.0.lock().map_err(|_| Error::Closed)?;
        if epoch.terminal {
            return Err(Error::Closed);
        }
        epoch.terminal = true;
        if let Some(current) = epoch.current.upgrade() {
            // Closing can race commit. Never replace a Discarded permit.
            if current
                .state
                .compare_exchange(
                    State::Ready as u8,
                    State::Active as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
                let _ = current.state.compare_exchange(
                    State::Pending as u8,
                    State::Discarded as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
            }
        }
        Ok(())
    }
    pub(crate) fn discard(&self) {
        let mut epoch = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !epoch.terminal {
            epoch.terminal = true;
            if let Some(current) = epoch.current.upgrade() {
                current
                    .state
                    .store(State::Discarded as u8, Ordering::Release);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_current_ready_attempt_commits_and_foreign_or_stale_bindings_fail() {
        let issuer = Issuer::default();
        let old = issuer.bind().unwrap();
        issuer.ready(&old).unwrap();
        let current = issuer.bind().unwrap();
        assert_eq!(old.state(), State::Discarded);
        assert_eq!(old.check_binding(), Err(Error::Conflict));
        assert_eq!(issuer.ready(&old), Err(Error::Conflict));
        assert_eq!(Issuer::default().ready(&current), Err(Error::Conflict));
        current.check_binding().unwrap();
        issuer.pending(&current, false).unwrap();
        assert_eq!(issuer.pending(&current, true), Err(Error::Conflict));
        issuer.ready(&current).unwrap();
        assert_eq!(current.state(), State::Ready);
        issuer.commit().unwrap();
        assert_eq!(current.state(), State::Active);
        issuer.discard();
        assert_eq!(current.state(), State::Active);
        assert!(matches!(issuer.bind(), Err(Error::Closed)));
    }
    #[test]
    fn direct_commit_of_unready_attempt_never_activates_it() {
        let issuer = Issuer::default();
        let pending = issuer.bind().unwrap();
        issuer.commit().unwrap();
        assert_eq!(pending.state(), State::Discarded);
        assert_eq!(issuer.ready(&pending), Err(Error::Closed));
    }
    #[test]
    fn repeated_restore_keeps_only_the_new_recovery_attempt_eligible() {
        let issuer = Issuer::default();
        let candidate = issuer.bind().unwrap();
        issuer.ready(&candidate).unwrap();
        issuer.recovery().unwrap();
        assert_eq!(candidate.state(), State::Discarded);
        assert_eq!(candidate.check_binding(), Err(Error::Conflict));
        let recovery = issuer.bind().unwrap();
        issuer.recovery().unwrap();
        recovery.check_binding().unwrap();
        issuer.pending(&recovery, true).unwrap();
        assert_eq!(issuer.pending(&recovery, false), Err(Error::Conflict));
        issuer.ready(&recovery).unwrap();
        issuer.recovery().unwrap();
        assert_eq!(recovery.state(), State::Ready);
        issuer.commit().unwrap();
        assert_eq!(recovery.state(), State::Active);
        assert_eq!(candidate.state(), State::Discarded);
    }
    #[test]
    fn discard_and_owner_close_cannot_be_revived_by_commit() {
        for ready in [false, true] {
            let issuer = Issuer::default();
            let permit = issuer.bind().unwrap();
            if ready {
                issuer.ready(&permit).unwrap();
            }
            issuer.discard();
            assert_eq!(permit.state(), State::Discarded);
            assert_eq!(issuer.commit(), Err(Error::Closed));
        }
        let issuer = Issuer::default();
        let permit = issuer.bind().unwrap();
        issuer.ready(&permit).unwrap();
        permit.close();
        issuer.commit().unwrap();
        assert_eq!(permit.state(), State::Discarded);
        let local = Permit::service_inputs();
        local.activate_service_inputs().unwrap();
        assert_eq!(local.state(), State::Active);
        local.close();
        assert_eq!(local.activate_service_inputs(), Err(Error::Closed));
    }
}
