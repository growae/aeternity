// aesc_fsm:noise_accept, aeternity fa2a6d7. Copyright (c) Aeternity developers.
// ISC notice: LICENSE.
use super::{Error, manager};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

fn retryable(error: manager::Error) -> bool {
    matches!(
        error,
        manager::Error::Listener(crate::listener::Error::Io(_))
    )
}

pub(super) fn fresh<T>(
    mut acquire: impl FnMut() -> Result<T, manager::Error>,
) -> Result<T, manager::Error> {
    for attempt in 0..3 {
        match acquire() {
            Err(error) if attempt < 2 && retryable(error) => (),
            result => return result,
        }
    }
    unreachable!("third attempt returns")
}

pub(super) async fn cached<T>(
    mut acquire: impl FnMut() -> Result<T, manager::Error>,
    deadline: Instant,
) -> Result<T, Error> {
    let mut delay = Duration::from_millis(10);
    loop {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        match acquire() {
            Ok(lease) => return Ok(lease),
            Err(error) if retryable(error) => (),
            Err(error) => return Err(Error::Listener(error)),
        }
        // The native cached clause has no retry-count base case. Retain its
        // eventual-success behavior without spinning on a persistent OS error.
        sleep_until((Instant::now() + delay).min(deadline)).await;
        delay = (delay * 2).min(Duration::from_secs(1));
    }
}

#[cfg(test)]
mod tests;
