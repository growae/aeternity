// aeapi:reward_txs, expiry_txs and hardfork_txs, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{forks, rewards};
use ae_codec::headers::KeyHeader;
use ae_execution::Event;
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{Trees, accounts::Account};
use ae_trie::{NodeWriter, Value};
use ae_types::{AccountPublicKey, Unsigned};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockEvent {
    Reward {
        account: AccountPublicKey,
        amount: Unsigned,
    },
    Fork {
        account: AccountPublicKey,
        amount: Unsigned,
    },
    Balance(Event),
}
#[derive(Debug)]
pub enum Error {
    Capacity,
    Reward(rewards::Error),
    Expiry(ae_execution::Error),
    Fork(forks::Error),
    Tree(ae_trie::Error),
    Account(ae_state::accounts::AccountError),
    Repository(crate::repository::Error),
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub events: usize,
    pub bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            events: 100_000,
            bytes: 8 << 20,
        }
    }
}
pub(crate) struct Budget {
    left: Limits,
}
impl Budget {
    pub fn new(left: Limits) -> Self {
        Self { left }
    }
    pub fn push(&mut self, out: &mut Vec<BlockEvent>, event: BlockEvent) -> Result<(), Error> {
        let amount = match &event {
            BlockEvent::Reward { amount, .. } | BlockEvent::Fork { amount, .. } => amount,
            BlockEvent::Balance(
                Event::OracleRefund { amount, .. } | Event::NameFeeLocked { amount },
            ) => amount,
            _ => {
                return Err(Error::Repository(crate::repository::Error::Corrupt(
                    "unexpected expiry event",
                )));
            }
        };
        self.left.events = self.left.events.checked_sub(1).ok_or(Error::Capacity)?;
        self.left.bytes = self
            .left
            .bytes
            .checked_sub(std::mem::size_of::<BlockEvent>())
            .and_then(|n| n.checked_sub(amount.as_bytes().len()))
            .ok_or(Error::Capacity)?;
        out.try_reserve(1).map_err(|_| Error::Capacity)?;
        out.push(event);
        Ok(())
    }
    pub fn extend(
        &mut self,
        out: &mut Vec<BlockEvent>,
        events: impl IntoIterator<Item = BlockEvent>,
    ) -> Result<(), Error> {
        for e in events {
            self.push(out, e)?;
        }
        Ok(())
    }
}

// The Rosetta caller supplies the NEXT key header and false fraud status,
// reconstructing the accounts of grant_fees on empty trees. Include locked
// coins and merge coincident beneficiaries. Native accounts to_list reverses
// trie traversal, so the result is in descending account-key order.
pub fn reward_events(
    next: &KeyHeader,
    schedule: &rewards::Schedule<'_>,
    limits: Limits,
) -> Result<Vec<BlockEvent>, Error> {
    let mut trees: Trees = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    rewards::grant(&mut trees, next, false, schedule).map_err(Error::Reward)?;
    let mut out = Vec::new();
    let mut budget = Budget::new(limits);
    for entry in trees.accounts.tree().iter() {
        let (key, value) = entry.map_err(Error::Tree)?;
        let Value::Bytes(value) = value else {
            return Err(Error::Repository(crate::repository::Error::Corrupt(
                "reward account value",
            )));
        };
        let key = key.as_slice();
        if key.len() != 64 {
            return Err(Error::Repository(crate::repository::Error::Corrupt(
                "reward account key",
            )));
        }
        let account = Account::deserialize(
            AccountPublicKey(std::array::from_fn(|i| (key[2 * i] << 4) | key[2 * i + 1])),
            &value,
        )
        .map_err(Error::Account)?;
        budget.push(
            &mut out,
            BlockEvent::Reward {
                account: account.public_key(),
                amount: account.balance().clone(),
            },
        )?;
    }
    out.reverse();
    Ok(out)
}

// Prune only names and oracles, from the predecessor of the next key block.
// Calls, migrations and block rewards are deliberately not applied here.
pub fn expiry_events<A: NodeWriter + Clone, S: NodeWriter + Clone>(
    trees: &Trees<A, S>,
    next_height: u64,
    protocol: Protocol,
    limits: Limits,
) -> Result<Vec<BlockEvent>, Error> {
    let mut next = trees.clone();
    let oracle = ae_execution::oracles::prune(&mut next.accounts, &mut next.oracles, next_height)
        .map_err(Error::Expiry)?;
    let names =
        ae_execution::names::prune(&mut next.accounts, &mut next.names, next_height, protocol)
            .map_err(Error::Expiry)?;
    // Native tx_env prepends newly emitted name events to the oracle events.
    let mut out = Vec::new();
    let mut budget = Budget::new(limits);
    budget.extend(
        &mut out,
        names.into_iter().chain(oracle).map(BlockEvent::Balance),
    )?;
    Ok(out)
}

pub fn fork_events(
    network: &NetworkProfile,
    custom: &forks::CustomForks,
    height: u64,
    limits: Limits,
) -> Result<Vec<BlockEvent>, Error> {
    fork_events_with_presets(network, custom, &Default::default(), height, limits)
}
pub fn fork_events_with_presets(
    network: &NetworkProfile,
    custom: &forks::CustomForks,
    presets: &forks::PresetForks,
    height: u64,
    limits: Limits,
) -> Result<Vec<BlockEvent>, Error> {
    let next = height.checked_add(1).ok_or(Error::Capacity)?;
    let Some(activation) = network
        .activations()
        .iter()
        .filter(|a| a.height == next)
        .min_by_key(|a| a.protocol)
    else {
        return Ok(vec![]);
    };
    let mut out = Vec::new();
    let mut budget = Budget::new(limits);
    if let Some(allocation) = custom.get(&activation.protocol) {
        // Custom forks use accounts/1 alone, including zeroes and duplicates.
        for (account, amount) in &allocation.accounts {
            budget.push(
                &mut out,
                BlockEvent::Fork {
                    account: *account,
                    amount: amount.clone(),
                },
            )?;
        }
        return Ok(out);
    }
    let migration = match presets.get(&activation.protocol) {
        Some(migration) => migration.clone(),
        None => forks::public(network, activation.protocol).map_err(Error::Fork)?,
    };
    budget.extend(
        &mut out,
        migration
            .allocations
            .accounts
            .into_iter()
            .chain(migration.allocations.extra)
            .map(|(account, amount)| BlockEvent::Fork { account, amount }),
    )?;
    budget.extend(
        &mut out,
        migration.contracts.into_iter().map(|c| BlockEvent::Fork {
            account: AccountPublicKey(c.key),
            amount: c.amount,
        }),
    )?;
    Ok(out)
}

#[cfg(test)]
pub(crate) mod tests;
