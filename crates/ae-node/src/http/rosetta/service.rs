use super::*;
use crate::{
    http::{Config, post},
    runtime,
};
use ae_sync::blocking;

pub(in crate::http) struct Request {
    pub operation: Operation,
    pub body: post::Body,
}
pub(in crate::http) async fn submit(
    posts: &post::Service,
    reservation: blocking::Reservation,
    parent: runtime::Handle,
    config: &Config,
    request: Request,
) -> Result<blocking::Retained<Response>, Response> {
    let updates = posts.updates();
    let limits = schema::Limits {
        body_bytes: config.body_bytes,
        ..Default::default()
    };
    let deadline = tokio::time::Instant::now() + config.timeout;
    let owner = parent.clone();
    let pending = reservation
        .submit(move |cancel| {
            let Request { operation, body } = request;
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
            let result = execute(
                operation,
                &input,
                owner.information.network.network_id(),
                &owner.information.build.version,
                &owner.information.build.revision,
                limits.body_bytes,
            );
            drop(update);
            check()?;
            let response = match result {
                Ok((code, body)) => finish(operation, code, body, limits),
                Err(response) => response,
            };
            check()?;
            Ok(response)
        })
        .map_err(post::cpu_error)?;
    let retained = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let response = match retained.value {
        Ok(response) if parent.status().ready => response,
        Ok(_) => Response::unavailable(false),
        Err(response) => response,
    };
    Ok(blocking::Retained {
        value: response,
        credits: retained.credits,
    })
}
