// apps/aeutils/priv/status and aeu_info:get_status, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;
use ae_codec::api::{self, ApiType};
use ae_protocol::{ConsensusAlgorithm, Protocol};
use ae_sync::{chain, peer::info::Metadata};
use ae_types::PeerPublicKey;
use std::fmt::Write;

const LABELS: [&str; 15] = [
    "Genesis block Hash",
    "Difficulty",
    "Syncing",
    "Sync progress",
    "Node version",
    "Node revision",
    "Peer count",
    "Peer connections (inbound)",
    "Peer connections (outbound)",
    "Pending transactions count",
    "Network id",
    "Peer pubkey",
    "Top key block hash",
    "Top block height",
    "Top block protocol",
];
const BYTES: usize = 16 << 10;

pub(super) fn protocol(version: u32) -> Result<String, Response> {
    let name = match Protocol::try_from(version).map_err(|_| unavailable())? {
        Protocol::Roma => "roma",
        Protocol::Minerva => "minerva",
        Protocol::Fortuna => "fortuna",
        Protocol::Lima => "lima",
        Protocol::Iris => "iris",
        Protocol::Ceres => "ceres",
        Protocol::Arcus => "arcus",
        Protocol::Salus => "salus",
    };
    Ok(format!("{version} ({name})"))
}
// ~s treats native binary bytes as Latin-1. Standard Unicode stdout encodes
// those code points; even UTF-8 input bytes must not be decoded a second way.
fn binary(bytes: &[u8]) -> Result<String, Response> {
    if bytes.len() > 1024 {
        return Err(limited());
    }
    Ok(bytes.iter().map(|b| char::from(*b)).collect())
}
pub(super) fn rows(values: [String; 15]) -> Result<Response, Response> {
    let width = LABELS.iter().map(|s| s.len()).max().unwrap();
    let size = values
        .iter()
        .try_fold(1usize, |n, v| {
            n.checked_add(width + 3)?.checked_add(v.len())
        })
        .ok_or_else(limited)?;
    if size > BYTES {
        return Err(limited());
    }
    let mut text = String::with_capacity(size);
    for (label, value) in LABELS.into_iter().zip(values) {
        write!(&mut text, "{label:width$} {value}\r\n").unwrap();
    }
    text.push('\n');
    Ok(Response::ok(text))
}
pub(super) struct Counts {
    pub peers: usize,
    pub inbound: usize,
    pub outbound: usize,
    pub pending: usize,
}
fn difficulty(target: u32, algorithm: ConsensusAlgorithm) -> Result<String, Response> {
    Ok(
        num_bigint::BigUint::from_bytes_be(difficulty_number(target, algorithm)?.as_bytes())
            .to_string(),
    )
}
fn difficulty_number(target: u32, algorithm: ConsensusAlgorithm) -> Result<Unsigned, Response> {
    Ok(match algorithm {
        ConsensusAlgorithm::Cuckoo => ae_consensus::target::Target(target)
            .difficulty()
            .map_err(|_| unavailable())?,
        ConsensusAlgorithm::OnDemand => 1338u64.into(),
        ConsensusAlgorithm::Hyperchain => u64::from(target).into(),
    })
}
pub(super) fn render(
    key: &chain::query::Key,
    progress: &chain::sync::lifecycle::Progress,
    counts: Counts,
    peer: PeerPublicKey,
    build: &Metadata,
) -> Result<Response, Response> {
    if !progress.percent.is_finite() || !(0.0..=100.0).contains(&progress.percent) {
        return Err(unavailable());
    }
    rows([
        api::encode(ApiType::KeyBlockHash, key.genesis.as_ref()),
        difficulty(key.header.target, key.algorithm)?,
        progress.syncing.to_string(),
        ae_vm_fate::diagnostic::float(progress.percent.to_bits()).map_err(|_| unavailable())?,
        binary(&build.version)?,
        binary(&build.revision)?,
        counts.peers.to_string(),
        counts.inbound.to_string(),
        counts.outbound.to_string(),
        counts.pending.to_string(),
        binary(key.network.network_id())?,
        api::encode(ApiType::PeerPubkey, peer.as_ref()),
        api::encode(ApiType::KeyBlockHash, key.selected.key.as_ref()),
        key.selected.height.to_string(),
        // The accepted selected header carries the actual protocol decision,
        // including community forks. Its micro top has the same key height.
        protocol(key.header.common.version)?,
    ])
}
pub(super) fn interactive(
    key: &chain::query::Key,
    progress: &chain::sync::lifecycle::Progress,
    counts: Counts,
    peer: PeerPublicKey,
    build: &Metadata,
) -> Result<Response, Response> {
    if !progress.percent.is_finite() || !(0.0..=100.0).contains(&progress.percent) {
        return Err(unavailable());
    }
    let difficulty = difficulty_number(key.header.target, key.algorithm)?;
    Ok(crate::admin::interactive::rendered(
        crate::cli::format::status(crate::cli::format::Status {
            genesis: key.genesis,
            key: key.selected.key,
            peer,
            height: key.selected.height,
            difficulty: &difficulty,
            syncing: progress.syncing,
            progress: progress.percent,
            version: &build.version,
            revision: &build.revision,
            network: key.network.network_id(),
            peers: counts.peers as u64,
            inbound: counts.inbound as u64,
            outbound: counts.outbound as u64,
            pending: counts.pending as u64,
        }),
    ))
}
#[cfg(test)]
mod tests;
