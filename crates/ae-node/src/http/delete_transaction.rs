// aehttp_dispatch_int:DeleteTxFromMempool, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, internal, post, response::Response};
use crate::runtime;
use ae_codec::api::{self, ApiType};
use ae_storage::pool::{Failure, worker};
use ae_types::Hash256;
use serde_json::{Value, json};

#[cfg(test)]
mod tests;

pub(super) fn decode(raw: &[u8]) -> Result<Hash256, Response> {
    // A checked 32-byte base58 value cannot need this many characters. Reject
    // excess length before quadratic base58 conversion, with the native error.
    let decoded = (raw.len() <= 128)
        .then(|| std::str::from_utf8(raw).ok())
        .flatten()
        .and_then(|s| api::decode_as(ApiType::TxHash, s).ok());
    decoded
        .and_then(|b| b.try_into().ok())
        .map(Hash256)
        .ok_or_else(|| Response::json(400, json!({"reason":"Invalid hash: hash"})))
}
fn result(value: Result<(), worker::Error>) -> Response {
    match value {
        Ok(()) => Response::json(200, json!({"status":"deleted"})),
        Err(worker::Error::Service(Failure::Policy(ae_mempool::pool::Error::AlreadyAccepted))) => {
            Response::json(404, json!({"reason":"included"}))
        }
        Err(worker::Error::Service(Failure::Policy(ae_mempool::pool::Error::NotFound))) => {
            Response::json(404, json!({"reason":"not_found"}))
        }
        Err(worker::Error::Saturated | worker::Error::RequestTooLarge) => {
            Response::unavailable(true)
        }
        Err(worker::Error::Service(Failure::Policy(e))) if e.is_operational() => {
            Response::unavailable(true)
        }
        Err(worker::Error::Stopped) => Response::unavailable(false),
        // A timeout or lost reply cannot establish whether deletion committed.
        Err(_) => Response::internal(),
    }
}
pub(super) fn finish(response: Response) -> Response {
    if !(500..600).contains(&response.status) {
        let Ok(body) = serde_json::from_slice::<Value>(&response.body) else {
            return Response::invalid_response();
        };
        if !super::model::valid(
            &format!("DeleteTxFromMempool:{}", response.status),
            &body,
            true,
        ) {
            return Response::invalid_response();
        }
    }
    response
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    raw: Vec<u8>,
) -> Result<internal::Completed, Response> {
    let update = internal::admit(parent.status().ready, posts.updates())?;
    let reservation = posts.reserve_query(64 << 10)?;
    let deadline = tokio::time::Instant::now() + config.timeout;
    let owner = parent.clone();
    let dispatch = posts.dispatch();
    let executor = tokio::runtime::Handle::current();
    let pending = reservation
        .submit(move |cancel| {
            let submit = || {
                let check = || {
                    if cancel.cancelled()
                        || tokio::time::Instant::now() >= deadline
                        || !owner.status().ready
                    {
                        Err(Response::unavailable(false))
                    } else {
                        Ok(())
                    }
                };
                let _lease = executor.block_on(dispatch.acquire(check))?;
                let hash = decode(&raw)?;
                let pool = owner
                    .worker_bindings()
                    .and_then(|b| b.admission.current())
                    .ok_or_else(|| Response::unavailable(false))?
                    .client;
                if cancel.cancelled() || !owner.status().ready {
                    return Err(Response::unavailable(false));
                }
                // Exactly one submission to the captured owner. Accepted mutations
                // drain on retirement; never retry them against a replacement.
                let ticket = pool.delete(hash).map_err(|e| result(Err(e)))?;
                Ok(executor.block_on(async {
                    #[cfg(feature = "test-support")]
                    dispatch.submitted(deadline).await;
                    match tokio::time::timeout_at(deadline, ticket).await {
                        Ok(value) => result(value),
                        Err(_) => Response::internal(),
                    }
                }))
            };
            (submit(), update)
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::internal())?
        .map_err(post::cpu_error)?;
    let (submitted, update) = reply.value;
    let response = submitted.unwrap_or_else(|response| response);
    Ok(internal::Completed {
        response: finish(response),
        update: Some(update),
        credits: Some(reply.credits),
    })
}
