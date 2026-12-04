// aehttp_dispatch_rosetta:constructionSubmit, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{construction, error};
use crate::{http::response::Response, runtime};
use ae_codec::api::{self, ApiType};
use ae_mempool::pool::{self as policy, Signed};
use ae_storage::pool::{self, worker};
use ae_sync::blocking;
use serde_json::{Value, json};
use std::{sync::Arc, time::Instant};

pub(super) enum Error {
    Rejected,
    Native,
    Operational(Response),
}
pub(super) trait Sink {
    fn push(&mut self, tx: Arc<Signed>) -> Result<(), Error>;
}
pub(super) fn execute(
    input: &Value,
    maximum: usize,
    sink: &mut impl Sink,
) -> Result<(u16, Value), Response> {
    if input["network_identifier"]["blockchain"] != "aeternity"
        || input["network_identifier"].get("network").is_none()
        || input.get("signed_transaction").is_none()
    {
        return Ok((501, json!({})));
    }
    let tx = match construction::signed(&input["signed_transaction"], maximum) {
        Ok(tx) => Arc::new(tx),
        Err(construction::Error::Invalid(_)) => return Err(Response::internal()),
        Err(construction::Error::Capacity) => return Err(Response::unavailable(true)),
    };
    let hash = tx.hash();
    match sink.push(tx) {
        Ok(()) => Ok((
            200,
            json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash,hash.as_ref())}}),
        )),
        Err(Error::Rejected) => Ok((500, error(5))),
        Err(Error::Native) => Err(Response::internal()),
        Err(Error::Operational(response)) => Err(response),
    }
}
pub(super) struct Live {
    pub parent: runtime::Handle,
    pub cancel: blocking::Cancellation,
    pub deadline: Instant,
}
fn failure(error: worker::Error, accepted: bool) -> Error {
    match error {
        worker::Error::Service(pool::Failure::Policy(error)) => {
            if error.is_operational() {
                Error::Operational(Response::unavailable(true))
            } else {
                Error::Rejected
            }
        }
        worker::Error::Saturated | worker::Error::RequestTooLarge => {
            Error::Operational(Response::unavailable(true))
        }
        worker::Error::Stopped if !accepted => Error::Operational(Response::unavailable(false)),
        // After acceptance, timeout, retirement or reply loss cannot prove the
        // transaction was rejected. Never rebind or replay this mutation.
        _ => Error::Native,
    }
}
impl Sink for Live {
    fn push(&mut self, tx: Arc<Signed>) -> Result<(), Error> {
        let check = || {
            if self.cancel.cancelled()
                || Instant::now() >= self.deadline
                || !self.parent.status().ready
            {
                Err(Error::Operational(Response::unavailable(false)))
            } else {
                Ok(())
            }
        };
        check()?;
        let binding = self
            .parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .ok_or_else(|| Error::Operational(Response::unavailable(false)))?;
        let hash = tx.hash();
        check()?;
        let ticket = binding
            .client
            .push(tx, policy::Event::Created, false)
            .map_err(|e| failure(e, false))?;
        // The admitted blocking job owns the update permit and ticket through
        // this bounded wait, even when the client disconnects. Cancellation
        // after push never becomes another push or a false rejection response.
        let result = ticket
            .wait_timeout(self.deadline.saturating_duration_since(Instant::now()))
            .map_err(|e| failure(e, true))?;
        match result.outcome {
            policy::PushOutcome::Accepted { hash: actual, .. } if actual == hash => Ok(()),
            _ => Err(Error::Native),
        }
    }
}

#[cfg(test)]
mod tests;
