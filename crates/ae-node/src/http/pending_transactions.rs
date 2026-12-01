// aehttp_dispatch_int:GetPendingTransactions, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, internal, post, response::Response, transaction};
use crate::runtime;
use ae_storage::pool::worker;

#[cfg(test)]
mod tests;

fn current(parent: &runtime::Handle, pool: &worker::Client) -> bool {
    pool.info().accepting
        && parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .is_some_and(|live| pool.same_worker(&live.client))
}
fn failure(error: worker::Error) -> Response {
    match error {
        worker::Error::Saturated | worker::Error::RequestTooLarge => Response::unavailable(true),
        worker::Error::Service(ae_storage::pool::Failure::Policy(e)) if e.is_operational() => {
            Response::unavailable(true)
        }
        worker::Error::Stopped => Response::unavailable(false),
        _ => Response::internal(),
    }
}
fn render(txs: &[std::sync::Arc<ae_mempool::pool::Signed>]) -> Response {
    match transaction::list(
        txs,
        transaction::Location::Pending,
        transaction::Limits {
            json_bytes: 8 << 20,
            work_bytes: 64 << 20,
            ..Default::default()
        },
    ) {
        Ok(body) => Response::json(200, body),
        Err(transaction::Error::ResourceLimit) => Response::unavailable(true),
        Err(_) => Response::internal(),
    }
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    v3: bool,
    strings: bool,
) -> Result<internal::Completed, Response> {
    let update = internal::admit(parent.status().ready, posts.updates())?;
    // Cover the complete pool snapshot, serialization, integer conversion,
    // validation and retained output before accepting any owner work.
    let reservation = posts.reserve_query(128 << 20)?;
    let deadline = tokio::time::Instant::now() + config.timeout;
    let pool = parent
        .worker_bindings()
        .and_then(|b| b.admission.current())
        .map(|g| g.client);
    let result = match &pool {
        Some(pool) => {
            let read = async {
                pool.pending(Default::default())
                    .map_err(failure)?
                    .await
                    .map_err(failure)
            };
            tokio::time::timeout_at(deadline, read)
                .await
                .unwrap_or_else(|_| Err(Response::unavailable(false)))
        }
        None => Err(Response::unavailable(false)),
    };
    let captured = pool.clone();
    let owner = parent.clone();
    let pending = reservation
        .submit(move |cancel| {
            let response = if cancel.cancelled()
                || tokio::time::Instant::now() >= deadline
                || !owner.status().ready
                || captured.as_ref().is_some_and(|p| !current(&owner, p))
            {
                Response::unavailable(false)
            } else {
                result.map(|held| render(&held.value)).unwrap_or_else(|r| r)
            };
            internal::finish(
                internal::Operation::PendingTransactions,
                v3,
                strings,
                response,
            )
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let response = if !parent.status().ready || pool.as_ref().is_some_and(|p| !current(parent, p)) {
        Response::unavailable(false)
    } else {
        reply.value
    };
    Ok(internal::Completed {
        response,
        update: Some(update),
        credits: Some(reply.credits),
    })
}
