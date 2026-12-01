// aec_peer_analytics:get_stats_for_client and aehttp_dispatch_int, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, internal, post, response::Response};
use crate::runtime;
use ae_codec::api::{self, ApiType};
use ae_sync::analytics::{self, Client, Snapshot};
use serde_json::{Value, json};

#[cfg(test)]
mod tests;

const ENTRIES: usize = 4096;
const SNAPSHOT_BYTES: usize = 16 << 20;
const RESPONSE_BYTES: usize = 32 << 20;
const WORK_BYTES: usize = 128 << 20;

fn failure(error: analytics::Error) -> Response {
    match error {
        analytics::Error::Busy | analytics::Error::Limit => Response::unavailable(true),
        _ => Response::internal(),
    }
}
fn current(parent: &runtime::Handle, captured: &Client) -> bool {
    parent
        .worker_bindings()
        .and_then(|b| b.analytics)
        .and_then(|b| b.current())
        .is_some_and(|now| now.same_owner(captured) && now.info().running)
}
fn enabled(parent: &runtime::Handle) -> Result<bool, Response> {
    match &parent.information.configuration {
        Some(client) => client
            .peer_analytics_enabled()
            .map_err(|_| Response::internal()),
        None => parent
            .information
            .peer_analytics_enabled
            .clone()
            .map_err(|_| Response::internal()),
    }
}
fn body(snapshot: &Snapshot, active: impl Fn() -> bool) -> Result<Value, Response> {
    // Account for base58 expansion, decimal conversion, JSX replacement and
    // JSON escaping before creating the encoded map or arbitrary-width numbers.
    let mut bytes = 128usize;
    if snapshot.stats.len() > ENTRIES {
        return Err(Response::unavailable(true));
    }
    for stat in snapshot.stats.values() {
        if !active() {
            return Err(Response::unavailable(false));
        }
        // Bound each non-linear base58/decimal conversion as well as aggregate
        // allocation. A caller cannot raise these HTTP costs via worker limits.
        if [
            stat.genesis.len(),
            stat.top.len(),
            stat.port.as_bytes().len(),
            stat.difficulty.as_bytes().len(),
        ]
        .into_iter()
        .any(|n| n > 4096)
        {
            return Err(Response::unavailable(true));
        }
        let host = match &stat.host {
            analytics::Host::Binary(b) => b.len().saturating_mul(6),
            analytics::Host::List(l) => l.len().saturating_mul(24),
        };
        let info = match &stat.info {
            analytics::PeerInfo::Resolved(i) => {
                [&i.network_id, &i.version, &i.os, &i.revision, &i.vendor]
                    .into_iter()
                    .try_fold(0usize, |n, b| n.checked_add(b.len().checked_mul(6)?))
            }
            _ => Some(0),
        }
        .ok_or_else(|| Response::unavailable(true))?;
        let hashes = stat
            .genesis
            .len()
            .checked_add(stat.top.len())
            .and_then(|n| n.checked_mul(2))
            .ok_or_else(|| Response::unavailable(true))?;
        let numbers = stat
            .port
            .as_bytes()
            .len()
            .checked_add(stat.difficulty.as_bytes().len())
            .and_then(|n| n.checked_mul(3))
            .ok_or_else(|| Response::unavailable(true))?;
        for n in [1024, host, info, hashes, numbers] {
            bytes = bytes
                .checked_add(n)
                .filter(|n| *n <= RESPONSE_BYTES)
                .ok_or_else(|| Response::unavailable(true))?;
        }
    }
    snapshot
        .stats
        .iter()
        .map(|(peer, stat)| {
            if !active() {
                return Err(Response::unavailable(false));
            }
            let fields: Result<serde_json::Map<String, Value>, Response> = stat
                .for_client()
                .into_iter()
                .map(|(key, value)| {
                    let value = match value {
                        analytics::Value::Binary(bytes) => {
                            Value::String(super::text::binary(&bytes))
                        }
                        analytics::Value::Integer(n) => serde_json::from_str(&n.to_string())
                            .map_err(|_| Response::internal())?,
                        analytics::Value::List(values) => {
                            values.into_iter().map(Value::from).collect()
                        }
                    };
                    Ok((key.into(), value))
                })
                .collect();
            Ok((
                api::encode(ApiType::PeerPubkey, &peer.0),
                Value::Object(fields?),
            ))
        })
        .collect::<Result<serde_json::Map<_, _>, _>>()
        .map(Value::Object)
}

pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    v3: bool,
    strings: bool,
) -> Result<internal::Completed, Response> {
    // Native GetNetworkStatus selects http_read, never http_update. The shared
    // bounded query executor supplies read admission and retained response bytes.
    if !parent.status().ready {
        return Err(Response::unavailable(false));
    }
    let reservation = posts.reserve_query(WORK_BYTES)?;
    let deadline = tokio::time::Instant::now() + config.timeout;
    let (captured, result) = match enabled(parent) {
        Ok(false) => (
            None,
            Err(Response::json(
                404,
                json!({"reason":"Network analytics disabled in node config"}),
            )),
        ),
        Err(response) => (None, Err(response)),
        Ok(true) => {
            let captured = parent
                .worker_bindings()
                .and_then(|b| b.analytics)
                .and_then(|b| b.current());
            let result = match &captured {
                Some(client) => match client.snapshot_bounded(ENTRIES, SNAPSHOT_BYTES) {
                    Ok(ticket) => tokio::time::timeout_at(deadline, ticket)
                        .await
                        .map_err(|_| Response::unavailable(false))
                        .and_then(|r| r.map_err(failure)),
                    Err(error) => Err(failure(error)),
                },
                None => Err(Response::internal()),
            };
            (captured, result)
        }
    };
    let owner = parent.clone();
    let generation = captured.clone();
    let pending = reservation
        .submit(move |cancel| {
            let response = if cancel.cancelled()
                || tokio::time::Instant::now() >= deadline
                || !owner.status().ready
            {
                Response::unavailable(false)
            } else if generation.as_ref().is_some_and(|g| !current(&owner, g)) {
                Response::internal()
            } else {
                result
                    .and_then(|held| {
                        body(&held.value, || {
                            !cancel.cancelled() && tokio::time::Instant::now() < deadline
                        })
                    })
                    .map(|b| Response::json(200, b))
                    .unwrap_or_else(|r| r)
            };
            internal::finish(internal::Operation::NetworkStatus, v3, strings, response)
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let response = if !parent.status().ready {
        Response::unavailable(false)
    } else if captured.as_ref().is_some_and(|g| !current(parent, g)) {
        Response::internal()
    } else {
        reply.value
    };
    Ok(internal::Completed {
        response,
        update: None,
        credits: Some(reply.credits),
    })
}
