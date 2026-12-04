use super::{Error, Timeout};
use std::time::Instant;
use tokio::sync::watch;

#[derive(Clone, Copy)]
enum State {
    Dormant(u64),
    Active(u64, Option<Instant>),
    Finished(u64),
    Expired,
}
#[derive(Clone)]
pub(super) struct Clock(watch::Sender<State>, u64);
impl Clock {
    pub fn new() -> Self {
        Self(watch::channel(State::Dormant(0)).0, 0)
    }
    pub fn start(&self, timeout: Timeout) -> Result<(), Error> {
        let deadline = match timeout {
            Timeout::Unbounded => None,
            Timeout::After(d) => Some(Instant::now().checked_add(d).ok_or(Error::Configuration)?),
        };
        let mut result = Err(Error::Configuration);
        self.0.send_if_modified(|state| {
            if !matches!(*state, State::Dormant(g) if g==self.1) {
                return false;
            }
            *state = State::Active(self.1, deadline);
            result = Ok(());
            true
        });
        result
    }
    // A new phase is explicit and only follows a successfully completed one.
    // Old acknowledgements retain their generation and cannot finish it.
    pub fn next(&self) -> Result<Self, Error> {
        self.check()?;
        let next = self.1.checked_add(1).ok_or(Error::Configuration)?;
        let mut result = Err(Error::Configuration);
        self.0.send_if_modified(|state| {
            if !matches!(*state,State::Finished(g)if g==self.1) {
                return false;
            }
            *state = State::Dormant(next);
            result = Ok(Self(self.0.clone(), next));
            true
        });
        result
    }
    pub fn check(&self) -> Result<(), Error> {
        self.0.send_if_modified(|state| {
            if matches!(state,State::Active(_,Some(d)) if Instant::now()>=*d) {
                *state = State::Expired;
                true
            } else {
                false
            }
        });
        if matches!(*self.0.borrow(), State::Expired) {
            Err(Error::NativeTimeout)
        } else {
            Ok(())
        }
    }
    pub fn finish(&self) -> Result<(), Error> {
        self.finish_generation(Some(self.1))
    }
    fn finish_generation(&self, generation: Option<u64>) -> Result<(), Error> {
        let mut result = Err(Error::Configuration);
        self.0.send_if_modified(|state| match *state {
            State::Active(g, deadline) if generation.is_none_or(|expected| g == expected) => {
                if deadline.is_some_and(|d| Instant::now() >= d) {
                    *state = State::Expired;
                    result = Err(Error::NativeTimeout);
                } else {
                    *state = State::Finished(g);
                    result = Ok(());
                }
                true
            }
            State::Expired => {
                result = Err(Error::NativeTimeout);
                false
            }
            _ => false,
        });
        result
    }
    pub fn end(&self) {
        // finish() is atomic with expiry and harmlessly rejects inactive or
        // already completed phases. Ignore that rejection for job teardown.
        let _ = self.finish_generation(None);
    }
    pub async fn expired(&self) -> Error {
        let mut changed = self.0.subscribe();
        loop {
            if self.check().is_err() {
                return Error::NativeTimeout;
            }
            let state = *changed.borrow_and_update();
            match state {
                State::Expired => return Error::NativeTimeout,
                State::Active(_, Some(deadline)) => {
                    tokio::select! {
                        biased;
                        r=changed.changed()=>if r.is_err(){return Error::Configuration},
                        _=tokio::time::sleep_until(deadline.into())=>{},
                    }
                }
                _ => {
                    if changed.changed().await.is_err() {
                        return Error::Configuration;
                    }
                }
            }
        }
    }
}
