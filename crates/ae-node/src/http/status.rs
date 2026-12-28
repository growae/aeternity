// aehttp_dispatch_ext:GetStatus, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, response::Response};
use crate::{configuration::resolution::ApplicationMode, runtime};
use ae_codec::api::{self, ApiType};
use ae_storage::pool::worker as pool;
use ae_sync::{chain, keys, network};
use serde_json::{Value, json};
use std::sync::Arc;

mod model;
#[cfg(test)]
mod presentation_tests;
#[cfg(test)]
mod tests;

pub(super) fn valid_response(body: &Value, v3: bool) -> bool {
    model::valid_response(body, v3)
}
fn failure(busy: bool) -> Response {
    if busy {
        Response::unavailable(true)
    } else {
        Response::internal()
    }
}
fn chain_failure(error: chain::Error) -> Response {
    failure(error == chain::Error::Busy)
}
fn key_failure(error: keys::Error) -> Response {
    failure(error == keys::Error::Busy)
}
fn pool_failure(error: pool::Error) -> Response {
    failure(error == pool::Error::Saturated)
}
// GetStatus emits the network ID and build labels as binaries through JSX.
// Apply its text conversion only to the response, preserving the profile bytes.
fn present(
    status: &mut Value,
    network_id: &[u8],
    version: &[u8],
    revision: &[u8],
    elapsed_ms: u128,
) {
    status["network_id"] = super::text::binary(network_id).into();
    status["node_version"] = super::text::binary(version).into();
    status["node_revision"] = super::text::binary(revision).into();
    status["uptime"] = model::uptime(elapsed_ms).into();
}

async fn body(parent: &runtime::Handle, config: &Config) -> Result<Value, Response> {
    let importer = parent.importer().ok_or_else(Response::internal)?;
    // Split one admission allowance between the two header samples. Sync
    // progress uses the other allowance under the same HTTP deadline.
    let header_wait = super::sync::read_wait(config) / 2;
    let key = importer
        .status_top_key(header_wait)
        .await
        .map_err(chain_failure)?;
    let information = &parent.information;
    let raw = model::raw_difficulty(key.header.target, key.algorithm)
        .map_err(|_| Response::internal())?;
    let difficulty = model::difficulty(&raw, key.algorithm);
    let hashrate = model::hashrate_input(
        key.header.target,
        key.algorithm,
        &information.expected_mine_rate,
    )
    .map_err(|_| Response::internal())?;
    let generation = parent.connections().and_then(|c| c.current());
    let progress = match &generation {
        Some(g) => g
            .sync
            .progress_wait(super::sync::read_wait(config))
            .await
            .map_err(|e| failure(e == chain::sync::Error::Busy))?,
        None if parent.mode() != ApplicationMode::Normal => chain::sync::lifecycle::Progress {
            syncing: false,
            percent: 100.0,
            target: 0,
            task: None,
        },
        None => return Err(Response::internal()),
    };
    let elapsed_ms = information.started.elapsed().as_millis();
    let protocols = model::protocols(
        key.network
            .activations()
            .iter()
            .map(|a| (a.protocol as u32, a.height))
            .collect(),
        key.header.common.version,
        key.network.community_fork(),
        &information.order,
    )
    .map_err(|_| Response::internal())?;
    let (peers, inbound, outbound) = match &generation {
        Some(g) => {
            let counts = g
                .network
                .metrics()
                .map_err(|e| failure(e == network::Error::Busy))?
                .wait()
                .await
                .map_err(|e| failure(e == network::Error::Busy))?;
            (
                counts
                    .verified
                    .checked_add(counts.unverified)
                    .ok_or_else(Response::internal)?,
                counts.registry.counts.inbound,
                counts.registry.counts.outbound,
            )
        }
        None => (0, 0, 0),
    };
    let bindings = parent.worker_bindings().ok_or_else(Response::internal)?;
    let admission = bindings
        .admission
        .current()
        .ok_or_else(Response::internal)?
        .client;
    let pool = admission
        .inspection()
        .map_err(pool_failure)?
        .await
        .map_err(pool_failure)?;
    let pending = pool
        .active
        .checked_add(pool.visited)
        .ok_or_else(Response::internal)?;
    let keys = parent
        .worker_bindings()
        .and_then(|w| w.keys)
        .and_then(|b| b.current())
        .ok_or_else(Response::internal)?;
    let peer_key = keys
        .peer_public_key()
        .map_err(key_failure)?
        .await
        .map_err(key_failure)?;
    // This is intentionally a later chain sample. The original status endpoint
    // reads dependencies sequentially; it does not offer a whole-node snapshot.
    let selected = importer
        .status_current(header_wait)
        .await
        .map_err(chain_failure)?;
    if !parent.status().ready {
        return Err(Response::unavailable(false));
    }
    let current = parent.connections().and_then(|c| c.current());
    let same_generation = match (&generation, &current) {
        (Some(a), Some(b)) => a.number == b.number && a.sync.same_owner(&b.sync),
        (None, None) => true,
        _ => false,
    };
    if !same_generation
        || parent
            .importer()
            .is_none_or(|c| !Arc::ptr_eq(&c, &importer))
        || !admission.info().accepting
        || !keys.info().accepting
        || !parent
            .worker_bindings()
            .and_then(|w| w.admission.current())
            .is_some_and(|p| p.client.same_worker(&admission))
        || !parent
            .worker_bindings()
            .and_then(|w| w.keys)
            .and_then(|b| b.current())
            .is_some_and(|k| k.same_worker(&keys))
    {
        return Err(Response::internal());
    }
    let mut status = json!({
        "genesis_key_block_hash":api::encode(ApiType::KeyBlockHash, key.genesis.as_ref()),
        "solutions":0, "difficulty":difficulty, "hashrate":hashrate,
        "syncing":progress.syncing, "sync_progress":progress.percent,
        "listening":true, "protocols":protocols,
        "peer_count":peers, "peer_connections":{"inbound":inbound,"outbound":outbound},
        "pending_transactions_count":pending,
        "peer_pubkey":api::encode(ApiType::PeerPubkey, peer_key.as_ref()),
        "top_key_block_hash":api::encode(ApiType::KeyBlockHash, selected.key.as_ref()),
        "top_block_height":selected.height,
    });
    present(
        &mut status,
        key.network.network_id(),
        &information.build.version,
        &information.build.revision,
        elapsed_ms,
    );
    Ok(status)
}
pub(super) async fn query(parent: &runtime::Handle, config: &Config) -> Result<Value, Response> {
    if !parent.status().ready {
        return Err(Response::unavailable(false));
    }
    tokio::time::timeout(config.timeout, body(parent, config))
        .await
        .map_err(|_| Response::internal())?
}
