use super::{Error, Read, View};
use ae_codec::headers::{Header, KeyHeader};
use ae_execution::{
    chain_history::{HeaderLink, Snapshot},
    contracts, transactions,
};
use ae_types::Hash256;
use ae_vm_fate::maps::MapOrder;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub(super) const VM_KEY_WINDOW: u64 = 256;

// A single preparation can need the selected tip for policy, parent
// trees and VM history. Reuse only its header after a full body read on
// this immutable view. A separate preparation always starts unchecked.
pub(super) struct TipView<'a, S> {
    view: &'a View<S>,
    checked: Option<Header>,
}

impl<'a, S> From<&'a View<S>> for TipView<'a, S> {
    fn from(view: &'a View<S>) -> Self {
        Self {
            view,
            checked: None,
        }
    }
}

impl<'a, S: Read> TipView<'a, S> {
    pub(super) fn view(&self) -> &'a View<S> {
        self.view
    }

    // Only an insertion that already checked the entire parent may use
    // this shortcut. Repair starts with an unchecked view.
    pub(super) fn extends_checked_tip_without_upgrade(&self, child: &KeyHeader) -> bool {
        self.view.status().tip == Some(Hash256(child.common.previous_hash))
            && self
                .checked
                .as_ref()
                .is_some_and(|parent| child.common.version == parent.common().version)
    }

    pub(super) fn tip_header(&mut self) -> Result<&Header, Error> {
        match self.checked {
            Some(ref header) => Ok(header),
            None => {
                let tip = self.view.status().tip.ok_or(Error::Uninitialized)?;
                Ok(self.checked.insert(self.view.require_block(tip)?.header()))
            }
        }
    }
}

// Pin the selected index and the candidate's branch from the same database
// view. Historical FATE still observes selected-versus-branch differences.
pub fn vm_history<S: Read>(
    view: &View<S>,
    branch: &KeyHeader,
    limit: usize,
) -> Result<Snapshot, Error> {
    vm_history_with_keys(view.into(), branch, limit, |_, _| {})
}

// Observe only full key blocks authenticated by this view. The supplied
// candidate and cached header links are not stored block reads.
pub(super) fn vm_history_with_keys<S: Read>(
    mut input: TipView<'_, S>,
    branch: &KeyHeader,
    limit: usize,
    mut observe: impl FnMut(Hash256, KeyHeader),
) -> Result<Snapshot, Error> {
    if limit == 0 {
        return Err(Error::ResourceLimit);
    }
    let branch_hash = Header::Key(branch.clone())
        .hash()
        .map_err(|_| Error::Corrupt("branch header"))?;
    let view = input.view();
    let tip = view.status().tip.ok_or(Error::Uninitialized)?;
    let top = input.tip_header()?;
    let top_hash = match top {
        Header::Key(_) => tip,
        Header::Micro(m) => Hash256(m.common.previous_key_hash),
    };
    fn link(k: &KeyHeader) -> HeaderLink {
        HeaderLink {
            height: k.common.height,
            previous_key: k.common.previous_key_hash,
        }
    }
    let mut cached = BTreeMap::from([(branch_hash.0, link(branch))]);
    let mut get =
        |cache: &mut BTreeMap<[u8; 32], HeaderLink>, h: Hash256| -> Result<HeaderLink, Error> {
            if let Some(k) = cache.get(&h.0) {
                return Ok(*k);
            }
            if cache.len() >= limit {
                return Err(Error::ResourceLimit);
            }
            let super::Block::Key(k) = view.require_block(h)? else {
                return Err(Error::Corrupt("key history"));
            };
            let entry = link(&k);
            cache.insert(h.0, entry);
            observe(h, k);
            Ok(entry)
        };
    let mut seen = [BTreeSet::new(), BTreeSet::new()];
    let mut next = [Some(branch_hash), Some(top_hash)];
    'common: loop {
        for side in 0..2 {
            let Some(h) = next[side] else { continue };
            if !seen[side].insert(h) {
                return Err(Error::Corrupt("key history cycle"));
            }
            if seen[1 - side].contains(&h) {
                break 'common;
            }
            let k = get(&mut cached, h)?;
            if h == view.identity().genesis {
                next[side] = None;
            } else {
                if k.height == 0 {
                    return Err(Error::Corrupt("foreign key genesis"));
                }
                let p = Hash256(k.previous_key);
                let previous = get(&mut cached, p)?;
                if previous.height.checked_add(1) != Some(k.height) {
                    return Err(Error::Corrupt("key history height"));
                }
                next[side] = Some(p);
            }
        }
        if next.iter().all(Option::is_none) {
            return Err(Error::Corrupt("no common key ancestor"));
        }
    }
    let floor = branch.common.height.saturating_sub(VM_KEY_WINDOW);
    let mut cursor = branch_hash;
    loop {
        let k = get(&mut cached, cursor)?;
        if k.height <= floor {
            break;
        }
        let p = Hash256(k.previous_key);
        let previous = get(&mut cached, p)?;
        if previous.height.checked_add(1) != Some(k.height) {
            return Err(Error::Corrupt("key history height"));
        }
        cursor = p;
    }
    let mut selected = BTreeMap::new();
    for height in floor
        ..branch
            .common
            .height
            .min(top.common().height.saturating_add(1))
    {
        let hash = view
            .canonical_key(height)?
            .ok_or(Error::Corrupt("missing canonical generation"))?;
        let k = get(&mut cached, hash)?;
        if k.height != height {
            return Err(Error::Corrupt("canonical generation height"));
        }
        selected.insert(height, hash.0);
    }
    Ok(Snapshot {
        selected,
        headers: cached,
    })
}
pub(super) fn with_history<O: MapOrder, R>(
    config: &transactions::Config<'_, O>,
    history: Arc<Snapshot>,
    network: &ae_protocol::NetworkProfile,
    f: impl FnOnce(&transactions::Config<'_, O>) -> R,
) -> R {
    let fate = config.fate.map(|old| contracts::fate::Config {
        control: old.control.clone(),
        context: old.context,
        order: old.order,
        overrides: old.overrides,
        environment: old.environment,
        history: history.clone(),
        auth_tx: old.auth_tx.clone(),
        metering_floor: old.metering_floor,
        diagnostic_profile: old.diagnostic_profile,
    });
    let aevm = config.aevm.map(|old| {
        let mut a = old.clone();
        a.environment.history = history;
        a
    });
    let bound = transactions::Config {
        control: config.control,
        network,
        consensus: config.consensus,
        fate: fate.as_ref(),
        aevm: aevm.as_ref(),
        signature_limits: config.signature_limits,
        channel_limits: config.channel_limits,
        name_claim_bid_timeout: config.name_claim_bid_timeout,
        channel_state_atoms: config.channel_state_atoms,
        oracle_limits: config.oracle_limits,
        fate_limits: config.fate_limits,
        maximum_fate_steps: config.maximum_fate_steps,
        aevm_limits: config.aevm_limits,
    };
    f(&bound)
}
