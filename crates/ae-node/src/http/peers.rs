// aehttp_dispatch_int:GetPeers and aec_peers, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, internal, post, response::Response};
use crate::runtime;
use ae_p2p::{
    address::{self, Address},
    registry::Direction,
};
use ae_sync::{
    network,
    network::admin::{Query, Selection, Snapshot},
};
use ae_vm_fate::{
    Limits,
    maps::{Traversal, order::binary_indices},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, future::Future};

#[cfg(test)]
mod tests;

const ENTRIES: usize = 1024;
const SNAPSHOT_BYTES: usize = 1 << 20;
const RESPONSE_BYTES: usize = 8 << 20;
const WORK_BYTES: usize = 128 << 20;
const SELECTIONS: [Selection; 4] = [
    Selection::ConnectedWithKeys(None),
    Selection::ConnectedWithKeys(Some(Direction::Inbound)),
    Selection::ConnectedWithKeys(Some(Direction::Outbound)),
    Selection::Blocked,
];
fn quota() -> Response {
    Response::unavailable(true)
}
fn selected(snapshot: &Snapshot) -> Result<&[Address], Response> {
    match snapshot {
        Snapshot::Peers(peers) | Snapshot::Connected { peers, .. } => Ok(peers),
        Snapshot::Count(_) => Err(Response::internal()),
    }
}
fn preflight(snapshots: &[Snapshot; 4]) -> Result<(), Response> {
    let mut bytes = 256usize;
    for snapshot in snapshots {
        if matches!(snapshot, Snapshot::Connected { keys, .. } if keys.len()>ENTRIES) {
            return Err(quota());
        }
        let peers = selected(snapshot)?;
        if peers.len() > ENTRIES {
            return Err(quota());
        }
        for p in peers {
            let port = p.port.as_ref().ok_or_else(Response::internal)?;
            if p.host.len() > 65536 || port.as_decimal().trim_start_matches('-').len() > 4096 {
                return Err(quota());
            }
            // Includes raw key/prefix/separators, quotes and worst-case JSON
            // escaping; JSX replacement text needs at most three bytes/input.
            let raw = 80usize
                .checked_add(p.host.len())
                .and_then(|n| n.checked_add(port.as_decimal().len()))
                .ok_or_else(quota)?;
            bytes = raw
                .checked_mul(6)
                .and_then(|n| bytes.checked_add(n + 3))
                .ok_or_else(quota)?;
            if bytes > RESPONSE_BYTES {
                return Err(quota());
            }
        }
    }
    Ok(())
}
fn encode(p: &Address) -> Result<Value, Response> {
    let encoded = address::encode(
        p.id,
        &p.host,
        p.port.as_ref().ok_or_else(Response::internal)?,
        address::Limits {
            bytes: SNAPSHOT_BYTES,
            host_bytes: 65536,
            userinfo_bytes: 256,
            port_digits: 4096,
        },
    )
    .map_err(|_| quota())?;
    Ok(Value::String(super::text::binary(&encoded)))
}
fn list(snapshot: Snapshot, connected: bool) -> Result<Value, Response> {
    match snapshot {
        Snapshot::Connected { keys, peers } if connected => {
            let key_refs: Vec<_> = keys.iter().map(|key| key.as_ref()).collect();
            let order = binary_indices(
                &key_refs,
                Traversal::ToList,
                Limits {
                    max_nodes: ENTRIES,
                    max_bytes: ENTRIES * 32,
                    ..Default::default()
                },
            )
            .map_err(|_| Response::internal())?;
            let length = peers.len();
            let mut selected: BTreeMap<_, _> = peers.into_iter().map(|p| (p.id, p)).collect();
            if selected.len() != length {
                return Err(Response::internal());
            }
            let mut values = Vec::with_capacity(length);
            for i in order {
                if let Some(peer) = selected.remove(&keys[i]) {
                    values.push(encode(&peer)?);
                }
            }
            if !selected.is_empty() {
                return Err(Response::internal());
            }
            Ok(Value::Array(values))
        }
        // gb_trees:values follows binary key order, retained by the registry.
        Snapshot::Peers(peers) if !connected => peers.iter().map(encode).collect(),
        _ => Err(Response::internal()),
    }
}
fn body(snapshots: [Snapshot; 4]) -> Result<Value, Response> {
    preflight(&snapshots)?;
    let [peers, inbound, outbound, blocked] = snapshots;
    Ok(
        json!({"peers":list(peers,true)?,"inbound":list(inbound,true)?,
        "outbound":list(outbound,true)?,"blocked":list(blocked,false)?}),
    )
}
async fn collect<F: Future<Output = Result<Snapshot, Response>>>(
    mut read: impl FnMut(Selection) -> F,
) -> Result<[Snapshot; 4], Response> {
    let mut snapshots = Vec::with_capacity(4);
    // Original dispatcher gathers all four lists before formatting any entry.
    for selection in SELECTIONS {
        snapshots.push(read(selection).await?);
    }
    Ok(snapshots.try_into().expect("four peer selections"))
}
async fn read(network: &network::Handle, selection: Selection) -> Result<Snapshot, Response> {
    let held = network
        .admin_peers(Query {
            selection,
            count: false,
            entries: ENTRIES,
            bytes: SNAPSHOT_BYTES,
        })
        .map_err(internal::network_failure)?
        .wait()
        .await
        .map_err(internal::network_failure)?;
    // Move, rather than clone, into pre-reserved HTTP memory. The network and
    // registry permits retire here, allowing a one-slot owner to read again.
    Ok(held.snapshot.value)
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    v3: bool,
    strings: bool,
) -> Result<internal::Completed, Response> {
    let update = internal::admit(parent.status().ready, posts.updates())?;
    let reservation = posts.reserve_query(WORK_BYTES)?;
    let deadline = tokio::time::Instant::now() + config.timeout;
    let generation = parent.connections().and_then(|c| c.current());
    let result = match &generation {
        Some(g) => tokio::time::timeout_at(deadline, collect(|s| read(&g.network, s)))
            .await
            .unwrap_or_else(|_| Err(Response::unavailable(false))),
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
            } else if captured
                .as_ref()
                .is_some_and(|g| !internal::network_current(&owner, g))
            {
                Response::internal()
            } else {
                result
                    .and_then(body)
                    .map(|b| Response::json(200, b))
                    .unwrap_or_else(|r| r)
            };
            internal::finish(internal::Operation::Peers, v3, strings, response)
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let response = if !parent.status().ready {
        Response::unavailable(false)
    } else if generation
        .as_ref()
        .is_some_and(|g| !internal::network_current(parent, g))
    {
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
