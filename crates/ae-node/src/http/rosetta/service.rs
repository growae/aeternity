use super::*;
use crate::{
    http::{Config, post},
    runtime,
};
use ae_storage::pool::worker;
use ae_sync::blocking;
use std::sync::Arc;

pub(in crate::http) struct Completed {
    pub response: Response,
    pub pool_credits: Option<worker::accounts::Credits>,
    pool: Option<worker::Client>,
    importer: Option<Arc<ae_sync::chain::Importer>>,
    state_used: bool,
}
impl Completed {
    fn error(response: Response) -> Self {
        Self {
            response,
            pool_credits: None,
            pool: None,
            importer: None,
            state_used: false,
        }
    }
}

pub(in crate::http) struct Request {
    pub operation: Operation,
    pub body: post::Body,
    pub importer: Option<Arc<ae_sync::chain::Importer>>,
}
pub(in crate::http) async fn submit(
    posts: &post::Service,
    reservation: blocking::Reservation,
    parent: runtime::Handle,
    config: &Config,
    request: Request,
) -> Result<blocking::Retained<Completed>, Response> {
    let updates = posts.updates();
    let limits = schema::Limits {
        body_bytes: config.body_bytes,
        ..Default::default()
    };
    let deadline = tokio::time::Instant::now() + config.timeout;
    let owner = parent.clone();
    let pending = reservation
        .submit(move |cancel| {
            let Request {
                operation,
                body,
                importer,
            } = request;
            let raw = match &body {
                post::Body::Complete(v) => schema::Body::Complete(v),
                post::Body::More(v) => schema::Body::More(v),
            };
            // Body validation precedes stability and queue admission. Preserve its
            // error even if the runtime stops while decoding an invalid request.
            let input = super::request(operation, raw, limits).map_err(schema::Error::response)?;
            drop(body);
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
            check()?;
            let update = if operation.update() {
                Some(
                    updates
                        .clone()
                        .try_acquire_owned()
                        .map_err(|_| Response::unavailable(!updates.is_closed()))?,
                )
            } else {
                None
            };
            let mut source = pool::Live::new(
                owner.clone(),
                importer.clone(),
                cancel.clone(),
                deadline.into_std(),
            );
            let result = if matches!(operation, Operation::Metadata | Operation::Mempool) {
                pool::execute(operation, &input, limits.body_bytes, &mut source)
            } else {
                execute(
                    operation,
                    &input,
                    owner.information.network.network_id(),
                    &owner.information.build.version,
                    &owner.information.build.revision,
                    limits.body_bytes,
                )
            };
            drop(update);
            check()?;
            source.check()?;
            let response = match result {
                Ok((code, body)) => finish(operation, code, body, limits),
                Err(response) => response,
            };
            check()?;
            source.check()?;
            Ok(Completed {
                response,
                pool_credits: source.credits,
                pool: source.pool,
                importer,
                state_used: source.state_used,
            })
        })
        .map_err(post::cpu_error)?;
    let retained = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let value = match retained.value {
        Ok(mut completed) => {
            if !parent.status().ready
                || completed
                    .pool
                    .as_ref()
                    .is_some_and(|p| !pool::current(&parent, p))
                || (completed.state_used
                    && !pool::same_importer(&parent, completed.importer.as_ref()))
            {
                completed.response = Response::unavailable(false);
            }
            completed
        }
        Err(response) => Completed::error(response),
    };
    Ok(blocking::Retained {
        value,
        credits: retained.credits,
    })
}
