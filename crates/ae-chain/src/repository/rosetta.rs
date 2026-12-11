// aeapi:format_block_txs. All inputs come from one immutable repository view.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Read, View, ledger, point};
use crate::{
    forks, rewards,
    rosetta::{self, BlockEvent, Error},
};
use ae_codec::headers::{Header, KeyHeader};
use ae_protocol::{ConsensusAlgorithm, NetworkProfile};
use ae_state::Trees;
use ae_trie::{Overlay, OverlayLimits};
use ae_types::Hash256;

pub struct Config<'a> {
    pub network: &'a NetworkProfile,
    pub reward_delay: u64,
    pub reward_policy: &'a rewards::Policy,
    pub custom_forks: &'a forks::CustomForks,
    pub preset_forks: &'a forks::PresetForks,
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub points: point::Limits,
    pub overlay: OverlayLimits,
    pub history: usize,
    pub events: rosetta::Limits,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            points: Default::default(),
            overlay: OverlayLimits {
                nodes: 8192,
                bytes: 8 << 20,
            },
            history: 1024,
            events: Default::default(),
        }
    }
}
fn next_key<S: Read>(view: &View<S>, height: u64) -> Result<Option<KeyHeader>, Error> {
    let key = view
        .canonical_key(height)
        .and_then(|h| h.map(|h| ledger::require_key(view, h)).transpose())
        .map_err(Error::Repository)?;
    if key.as_ref().is_some_and(|key| key.common.height != height) {
        return Err(Error::Repository(super::Error::Corrupt(
            "Rosetta canonical key height",
        )));
    }
    Ok(key)
}
pub fn collect<S: Read>(
    source: &View<S>,
    key: &KeyHeader,
    config: Config<'_>,
    limits: Limits,
) -> Result<Vec<BlockEvent>, Error> {
    if !source.identity().matches(config.network) {
        return Err(Error::Repository(super::Error::Identity));
    }
    // One meter is shared by history, canonical lookups and both expiry tries.
    let view = point::view(source, limits.points).map_err(Error::Repository)?;
    let height = key.common.height;
    let next_height = height.checked_add(1).ok_or(Error::Capacity)?;
    let mut out = Vec::new();
    let mut budget = rosetta::Budget::new(limits.events);
    if view.identity().algorithm_at(height) != ConsensusAlgorithm::Hyperchain {
        // The native non-HC path reads the top even below the reward delay.
        let top = view
            .status()
            .tip
            .ok_or(Error::Repository(super::Error::Uninitialized))?;
        let top = view.require_header(top).map_err(Error::Repository)?;
        let top = match top {
            Header::Key(h) => h,
            Header::Micro(m) => ledger::require_key(&view, Hash256(m.common.previous_key_hash))
                .map_err(Error::Repository)?,
        };
        if height >= config.reward_delay && height < top.common.height {
            let next = next_key(&view, next_height)?.ok_or(Error::Repository(
                super::Error::MissingCanonicalKey(next_height),
            ))?;
            let history = ledger::reward_history(
                &view,
                Hash256(next.common.previous_key_hash),
                next_height,
                config.reward_delay,
                limits.history,
            )
            .map_err(Error::Repository)?;
            let schedule = rewards::Schedule {
                history: &history,
                delay: config.reward_delay,
                policy: config.reward_policy,
                max_history: limits.history,
                genesis_hash: view.identity().genesis,
            };
            budget.extend(
                &mut out,
                rosetta::reward_events(&next, &schedule, limits.events)?,
            )?;
        }
    }
    if let Some(next) = next_key(&view, next_height)? {
        let previous = Hash256(next.common.previous_hash);
        let header = view.require_header(previous).map_err(Error::Repository)?;
        let record = view.require_record(previous).map_err(Error::Repository)?;
        if record.roots.state.hash().0 != header.common().state_hash {
            return Err(Error::Repository(super::Error::Corrupt(
                "Rosetta expiry state binding",
            )));
        }
        // Preserve lazy reads: expiry does not need contract, call or channel
        // nodes. Roots and auxiliary caches still belong to the same record.
        let trees = Trees::from_roots_lazy(
            &record.roots.state,
            record.roots.names,
            record.roots.oracles,
            Overlay::new(view.source().clone(), limits.overlay),
        );
        let network = view
            .protocol_profile(config.network, next_height, limits.history)
            .map_err(Error::Repository)?;
        let protocol = network
            .protocol_at(next_height)
            .map_err(|e| Error::Repository(super::Error::Protocol(e)))?;
        budget.extend(
            &mut out,
            rosetta::expiry_events(&trees, next_height, protocol, limits.events)?,
        )?;
    }
    budget.extend(
        &mut out,
        rosetta::fork_events_with_presets(
            config.network,
            config.custom_forks,
            config.preset_forks,
            height,
            limits.events,
        )?,
    )?;
    Ok(out)
}

#[cfg(test)]
mod tests;
