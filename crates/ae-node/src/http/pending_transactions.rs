// aehttp_dispatch_int:GetPendingTransactions, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, internal, post, response::Response, transaction};
use crate::runtime;
use ae_storage::pool::worker;

const REQUEST_BYTES: usize = 128 << 20;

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
fn render(
    txs: &[std::sync::Arc<ae_mempool::pool::Signed>],
) -> Result<transaction::PendingPage, Response> {
    transaction::pending_list(
        txs,
        transaction::Limits {
            json_bytes: 8 << 20,
            work_bytes: 64 << 20,
            ..Default::default()
        },
    )
    .map_err(|error| match error {
        transaction::Error::ResourceLimit => Response::unavailable(true),
        _ => Response::internal(),
    })
}

fn finish(page: Result<transaction::PendingPage, Response>, v3: bool, strings: bool) -> Response {
    let operation = internal::Operation::PendingTransactions;
    match page {
        // Convert and validate the original Value. Serializing and parsing a
        // first response here would retain a second copy of the escaped page.
        Ok(page) => page.finish(&format!("{}:200", operation.id()), v3, strings),
        Err(response) => internal::finish(operation, v3, strings, response),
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
    let reservation = posts.reserve_query(REQUEST_BYTES)?;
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
                Err(Response::unavailable(false))
            } else {
                result.and_then(|held| render(&held.value))
            };
            finish(response, v3, strings)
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
