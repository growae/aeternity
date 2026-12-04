// aehttp_dispatch_int:GetChannelsFsmCount and aesc_fsm, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, internal, post, response::Response};
use crate::runtime;
use serde_json::json;

#[cfg(test)]
mod tests;

pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    v3: bool,
) -> Result<internal::Completed, Response> {
    if !parent.status().ready {
        return Err(Response::unavailable(false));
    }
    // The original selects http_read. Reserve read work and retain its output
    // credit through transmission; never acquire a transaction update permit.
    let reservation = posts.reserve_query(64 << 10)?;
    let deadline = tokio::time::Instant::now() + config.timeout;
    let owner = parent.clone();
    let pending = reservation
        .submit(move |cancel| {
            let response = if cancel.cancelled()
                || tokio::time::Instant::now() >= deadline
                || !owner.status().ready
            {
                Response::unavailable(false)
            } else {
                owner
                    .information
                    .channel_registry
                    .active()
                    .map(|count| Response::json(200, json!({"count":count})))
                    .unwrap_or_else(|_| Response::internal())
            };
            // Neither native schema declares query parameters for this route.
            internal::finish(internal::Operation::ChannelCount, v3, false, response)
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    Ok(internal::Completed {
        response: if parent.status().ready {
            reply.value
        } else {
            Response::unavailable(false)
        },
        update: None,
        credits: Some(reply.credits),
    })
}
