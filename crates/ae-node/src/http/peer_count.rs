// aehttp_dispatch_int:GetPeerCount, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, internal, post, response::Response};
use crate::runtime;
use ae_p2p::{discovery::Target, registry::Direction};
use ae_sync::{
    network,
    network::admin::{Query, Selection, Snapshot},
    runtime::connection,
};
use serde_json::{Value, json};
use std::future::Future;

#[cfg(test)]
mod tests;

const SELECTIONS: [Selection; 5] = [
    Selection::Connected(Some(Direction::Inbound)),
    Selection::Connected(Some(Direction::Outbound)),
    Selection::Available(Target::Verified),
    Selection::Available(Target::Unverified),
    Selection::Blocked,
];

fn body(counts: [usize; 5]) -> Value {
    let [inbound, outbound, verified, unverified, blocked] = counts;
    json!({"connected":{"inbound":inbound,"outbound":outbound},
        "available":{"verified":verified,"unverified":unverified},"blocked":blocked})
}
fn failure(error: network::Error) -> Response {
    match error {
        network::Error::Busy => Response::unavailable(true),
        _ => Response::internal(),
    }
}
async fn collect<F: Future<Output = Result<usize, Response>>>(
    mut read: impl FnMut(Selection) -> F,
) -> Result<[usize; 5], Response> {
    let mut counts = [0; 5];
    // These are five successive registry reads, not an atomic snapshot or
    // aggregate pool metrics. In particular, available excludes selected and
    // standby peers and does not run expiry maintenance.
    for (slot, selection) in counts.iter_mut().zip(SELECTIONS) {
        *slot = read(selection).await?;
    }
    Ok(counts)
}
async fn count(network: &network::Handle, selection: Selection) -> Result<usize, Response> {
    let held = network
        .admin_peers(Query {
            selection,
            count: true,
            entries: 0,
            bytes: 0,
        })
        .map_err(failure)?
        .wait()
        .await
        .map_err(failure)?;
    match held.snapshot.value {
        // The scalar transfers to the already-reserved HTTP result quota.
        // Release each registry/network reply before the next read, so even
        // a one-slot network can serve all five selections.
        Snapshot::Count(count) => Ok(count),
        Snapshot::Peers(_) => Err(Response::internal()),
    }
}
fn current(parent: &runtime::Handle, captured: &connection::Generation) -> bool {
    captured.network.status().ready
        && parent
            .connections()
            .and_then(|c| c.current())
            .is_some_and(|now| now.number == captured.number && now.sync.same_owner(&captured.sync))
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    strings: bool,
) -> Result<internal::Completed, Response> {
    let update = internal::admit(parent.status().ready, posts.updates())?;
    // Five machine-sized counts and their fixed JSON/schema response. Quota
    // is held before any read and remains held through socket transmission.
    let reservation = posts.reserve_query(64 << 10)?;
    let deadline = tokio::time::Instant::now() + config.timeout;
    let generation = parent.connections().and_then(|c| c.current());
    let result = match &generation {
        Some(g) => tokio::time::timeout_at(deadline, collect(|s| count(&g.network, s)))
            .await
            .unwrap_or_else(|_| Err(Response::unavailable(false))),
        // A disabled or missing peer service is not evidence of zero peers.
        None => Err(Response::internal()),
    };
    let owner = parent.clone();
    let captured = generation.clone();
    let pending = reservation
        .submit(move |cancel| {
            let response = if cancel.cancelled()
                || tokio::time::Instant::now() >= deadline
                || !owner.status().ready
            {
                Response::unavailable(false)
            } else if captured.as_ref().is_some_and(|g| !current(&owner, g)) {
                Response::internal()
            } else {
                result
                    .map(|counts| Response::json(200, body(counts)))
                    .unwrap_or_else(|r| r)
            };
            internal::finish(internal::Operation::PeerCount, true, strings, response)
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let response = if !parent.status().ready {
        Response::unavailable(false)
    } else if generation.as_ref().is_some_and(|g| !current(parent, g)) {
        Response::internal()
    } else {
        reply.value
    };
    Ok(internal::Completed {
        response,
        update: Some(update),
        credits: Some(reply.credits),
    })
}
